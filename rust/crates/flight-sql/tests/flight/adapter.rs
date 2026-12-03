use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_flight::{FlightData, FlightDescriptor, SchemaAsIpc};
use arrow_ipc::writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;
use rtdb_adapter::{Outcome, Rows, proto};
use rtdb_flight_sql::{AdapterCall, AdapterRead, AdapterRoute, FlightConfig};
use rtdb_node::SessionIdentity;
use tonic::Code;

use super::{Client, Running};

#[derive(Debug)]
struct SurvivingRead;

#[async_trait::async_trait]
impl AdapterRoute for SurvivingRead {
    async fn read(&self, call: AdapterCall, request: proto::ReadRequest) -> Outcome<AdapterRead> {
        assert_eq!(call.database.name(), "tenant");
        assert_eq!(call.principal.user(), Some("xtdb"));
        assert_eq!(request.at, Some(11));
        Err(proto::refusal::Reason::JournalRegressed(
            proto::refusal::JournalRegressed {
                head: Some(proto::Cut {
                    incarnation: Bytes::from_static(&[17; 32]),
                    position: 7,
                    time_micros: Some(51),
                }),
            },
        ))
    }
}

fn read_request() -> Vec<FlightData> {
    let schema = Rows::schema();
    let options = IpcWriteOptions::default();
    let mut command: FlightData = SchemaAsIpc::new(&schema, &options).into();
    command.flight_descriptor = Some(FlightDescriptor::new_cmd("rtdb.adapter.v1.read"));
    let (_, batch) = IpcDataGenerator::default()
        .encode(
            &RecordBatch::new_empty(schema),
            &mut DictionaryTracker::new(false),
            &options,
            &mut CompressionContext::default(),
        )
        .unwrap();
    let mut frame: FlightData = batch.into();
    frame.app_metadata = proto::ReadRequest {
        incarnation: Some(Bytes::from_static(&[17; 32])),
        at: Some(11),
        ..Default::default()
    }
    .encode_to_vec()
    .into();
    vec![command, frame]
}

#[tokio::test]
async fn adapter_read_returns_the_surviving_cut_on_its_authenticated_placement() {
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter_route: Some(Arc::new(SurvivingRead)),
            ..Default::default()
        },
        &["tenant", "other"],
    )
    .await;
    let mut client =
        Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let request = client.request(stream::iter(read_request()));
    let response: Vec<_> = client
        .client
        .do_exchange(request)
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    let [_, reply] = response.as_slice() else {
        panic!("expected the schema and one Read reply");
    };
    let reply = proto::ReadReply::decode(reply.app_metadata.clone()).unwrap();
    let Some(proto::read_reply::Outcome::Refusal(refusal)) = reply.outcome else {
        panic!("expected a typed Read refusal");
    };
    let Some(proto::refusal::Reason::JournalRegressed(regressed)) = refusal.reason else {
        panic!("expected a surviving journal cut");
    };
    let head = regressed.head.unwrap();
    assert_eq!(head.incarnation.as_ref(), &[17; 32]);
    assert_eq!(head.position, 7);

    let mut request = client.request(stream::iter(read_request()));
    request
        .metadata_mut()
        .insert("x-xtdb-database", "other".parse().unwrap());
    assert_eq!(
        client.client.do_exchange(request).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    client.headers.remove("cookie");
    client
        .headers
        .insert("authorization", "Bearer unknown-session".parse().unwrap());
    let request = client.request(stream::iter(read_request()));
    assert_eq!(
        client.client.do_exchange(request).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    running.stop().await;
}

#[derive(Debug)]
struct HeldRead(std::sync::Mutex<Option<Arc<()>>>);

#[async_trait::async_trait]
impl AdapterRoute for HeldRead {
    async fn read(&self, _: AdapterCall, request: proto::ReadRequest) -> Outcome<AdapterRead> {
        use rtdb_storage::{HeldView, ReadLease, sealing::PlaintextView};
        let owner = self.0.lock().unwrap().take().unwrap();
        let held = Arc::new(HeldView::new(owner, Vec::new()));
        let lease = Arc::new(ReadLease::until(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        ));
        let delivery = PlaintextView::new(rtdb_columnar::MemoryBudget::new(1 << 20));
        delivery
            .reading(async {
                PlaintextView::track_protected_cut(held, lease).unwrap();
            })
            .await;
        let page = proto::ReadPage {
            cut: Some(proto::Cut {
                incarnation: request.incarnation.unwrap(),
                position: request.at.unwrap(),
                time_micros: Some(51),
            }),
            complete: true,
            ..Default::default()
        };
        Ok(AdapterRead {
            chunks: stream::once(async move { Ok((page, Rows::empty())) }).boxed(),
            delivery,
        })
    }
}

#[tokio::test]
async fn adapter_read_egress_keeps_the_view_after_the_terminal_reply() {
    let owner = Arc::new(());
    let lifetime = Arc::downgrade(&owner);
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter_route: Some(Arc::new(HeldRead(std::sync::Mutex::new(Some(owner))))),
            ..Default::default()
        },
        &["tenant"],
    )
    .await;
    let mut client =
        Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let request = client.request(stream::iter(read_request()));
    let response: Vec<_> = client
        .client
        .do_exchange(request)
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    let [_, reply] = response.as_slice() else {
        panic!("expected the schema and one Read reply");
    };
    let reply = proto::ReadReply::decode(reply.app_metadata.clone()).unwrap();
    let Some(proto::read_reply::Outcome::Page(page)) = reply.outcome else {
        panic!("expected a successful Read page");
    };
    assert!(page.complete);
    assert_eq!(page.cut.unwrap().position, 11);
    let mut status = running.server.watch_status();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while status.borrow_and_update().active_calls != 0 {
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(lifetime.upgrade().is_some());

    drop(client);
    running.stop().await;
    assert!(lifetime.upgrade().is_none());
}
