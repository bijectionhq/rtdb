use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use arrow_array::RecordBatch;
use arrow_flight::{FlightData, FlightDescriptor, SchemaAsIpc};
use arrow_ipc::writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;
use rtdb_adapter::{DatabaseId, Outcome, Rows, SubmitResult, WriterBinding, proto};
use rtdb_flight_sql::{AdapterCall, AdapterHoldRoute, AdapterLifecycleRoute, AdapterRead, AdapterRoute, AdapterSubmitRoute, FlightConfig};
use rtdb_node::SessionIdentity;
use rtdb_types::kernel::{Epoch, DatabaseId as KernelDatabaseId};
use tonic::Code;

use super::{Client, Running};

const TENANT: DatabaseId = DatabaseId([17; 16]);

#[derive(Debug)]
struct SurvivingRead;

#[async_trait::async_trait]
impl AdapterRoute for SurvivingRead {
    fn database_id(&self, _: &AdapterCall) -> Option<DatabaseId> {
        Some(TENANT)
    }

    async fn read(&self, call: AdapterCall, request: proto::ReadRequest) -> Outcome<AdapterRead> {
        assert_eq!(call.database.name(), "tenant");
        assert_eq!(call.principal.user(), Some("xtdb"));
        assert_eq!(request.at, Some(11));
        Err(proto::refusal::Reason::LogRegressed(
            proto::refusal::LogRegressed {
                head: Some(proto::Cut {
                    database_id: TENANT.to_wire(),
                    position: 7,
                    time_micros: Some(51),
                }),
            },
        ))
    }
}

fn read_request() -> Vec<FlightData> {
    adapter_request(
        "rtdb.adapter.v1.read",
        [proto::ReadRequest {
            database_id: Some(TENANT.to_wire()),
            at: Some(11),
            ..Default::default()
        }],
    )
}

fn adapter_request(
    command: &str,
    requests: impl IntoIterator<Item = impl Message>,
) -> Vec<FlightData> {
    let schema = Rows::schema();
    let options = IpcWriteOptions::default();
    let mut schema_frame: FlightData = SchemaAsIpc::new(&schema, &options).into();
    schema_frame.flight_descriptor = Some(FlightDescriptor::new_cmd(command.to_owned()));
    let (_, batch) = IpcDataGenerator::default()
        .encode(
            &RecordBatch::new_empty(schema),
            &mut DictionaryTracker::new(false),
            &options,
            &mut CompressionContext::default(),
        )
        .unwrap();
    let batch: FlightData = batch.into();
    std::iter::once(schema_frame)
        .chain(requests.into_iter().map(|request| FlightData {
            app_metadata: request.encode_to_vec().into(),
            ..batch.clone()
        }))
        .collect()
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
    let Some(proto::refusal::Reason::LogRegressed(regressed)) = refusal.reason else {
        panic!("expected a surviving log cut");
    };
    let head = regressed.head.unwrap();
    assert_eq!(head.database_id.as_ref(), &[17; 16]);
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
    fn database_id(&self, _: &AdapterCall) -> Option<DatabaseId> {
        Some(TENANT)
    }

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
                database_id: request.database_id.unwrap(),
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

#[derive(Debug, Default)]
struct OrderedSubmit {
    bindings: AtomicUsize,
    submissions: Mutex<Vec<i64>>,
}

#[async_trait::async_trait]
impl AdapterSubmitRoute for OrderedSubmit {
    async fn bind_writer(&self, call: &AdapterCall) -> Outcome<WriterBinding> {
        assert_eq!(call.database.name(), "tenant");
        assert_eq!(call.principal.user(), Some("xtdb"));
        self.bindings.fetch_add(1, Ordering::Relaxed);
        Ok(WriterBinding {
            database: TENANT,
            db_log: KernelDatabaseId([17; 32]),
            epoch: Epoch(9),
        })
    }

    async fn submit(
        &self,
        call: &AdapterCall,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        _: Rows,
    ) -> Outcome<SubmitResult> {
        assert_eq!(call.database.name(), "tenant");
        assert_eq!(writer.epoch, Epoch(9));
        let time = request.requested_micros.unwrap();
        self.submissions.lock().unwrap().push(time);
        Ok(SubmitResult::Validated(proto::Validated {
            cut: Some(proto::Cut {
                database_id: writer.database.to_wire(),
                position: time as u64,
                time_micros: Some(time),
            }),
            ..Default::default()
        }))
    }
}

#[tokio::test]
async fn adapter_submit_uses_one_authenticated_writer_binding() {
    let submit = Arc::new(OrderedSubmit::default());
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter_submit: Some(submit.clone()),
            ..Default::default()
        },
        &["tenant"],
    )
    .await;
    let mut client =
        Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let requests = || {
        adapter_request(
            "rtdb.adapter.v1.submit",
            [51, 52].map(|time| proto::SubmitRequest {
                database_id: TENANT.to_wire(),
                retry_key: Bytes::from(vec![time as u8; 16]),
                requested_micros: Some(time),
                ..Default::default()
            }),
        )
    };

    let mut invalid = requests();
    invalid[0].app_metadata = Bytes::from_static(b"unexpected schema metadata");
    let request = client.request(stream::iter(invalid));
    assert_eq!(
        client.client.do_exchange(request).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(submit.bindings.load(Ordering::Relaxed), 0);

    let request = client.request(stream::iter(requests()));
    let response: Vec<_> = client
        .client
        .do_exchange(request)
        .await
        .unwrap()
        .into_inner()
        .try_collect()
        .await
        .unwrap();
    let [_, first, second] = response.as_slice() else {
        panic!("expected the schema and two Submit replies");
    };
    for (reply, requested_time) in [first, second].into_iter().zip([51, 52]) {
        let reply = proto::SubmitReply::decode(reply.app_metadata.clone()).unwrap();
        let Some(proto::submit_reply::Outcome::Validated(validated)) = reply.outcome else {
            panic!("expected a validated Submit reply");
        };
        assert_eq!(validated.cut.unwrap().position, requested_time as u64);
        assert_eq!(validated.requested_micros, Some(requested_time));
    }
    assert_eq!(submit.bindings.load(Ordering::Relaxed), 1);
    assert_eq!(*submit.submissions.lock().unwrap(), [51, 52]);
    running.stop().await;
}

#[derive(Debug)]
struct RecordedHold;

#[async_trait::async_trait]
impl AdapterHoldRoute for RecordedHold {
    fn database_id(&self, _: &AdapterCall) -> Option<DatabaseId> {
        Some(TENANT)
    }

    async fn hold(&self, call: &AdapterCall, request: rtdb_adapter::FeedHoldRequest) -> Outcome<proto::Cut> {
        assert_eq!(call.database.name(), "tenant");
        Ok(proto::Cut { database_id: TENANT.to_wire(), position: request.after.0 + 1, time_micros: Some(request.until.0) })
    }
}

async fn hold(client: &mut Client, database: DatabaseId) -> proto::hold_reply::Outcome {
    let request = client.request(stream::iter(adapter_request(
        "rtdb.adapter.v1.hold",
        [proto::HoldRequest { database_id: database.to_wire(), hold_id: 3, after: 4, until_micros: Some(99) }],
    )));
    let response: Vec<_> = client.client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
    let [_, reply] = response.as_slice() else { panic!("expected the schema and one Hold reply") };
    proto::HoldReply::decode(reply.app_metadata.clone()).unwrap().outcome.unwrap()
}

#[tokio::test]
async fn adapter_hold_is_served_by_its_registered_route_and_one_for_another_database_is_gone() {
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig { adapter_hold: Some(Arc::new(RecordedHold)), ..Default::default() },
        &["tenant"],
    )
    .await;
    let mut client =
        Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let proto::hold_reply::Outcome::Recorded(cut) = hold(&mut client, TENANT).await else { panic!("expected a recorded hold") };
    assert_eq!(cut.position, 5);
    let proto::hold_reply::Outcome::Refusal(refusal) = hold(&mut client, DatabaseId([18; 16])).await else { panic!("expected a refusal") };
    assert!(matches!(refusal.reason, Some(proto::refusal::Reason::Gone(_))));
    running.stop().await;
}

#[derive(Debug, Default)]
struct RecordedLifecycle {
    creates: Arc<std::sync::Mutex<Vec<(String, String)>>>,
}

struct BoundLifecycle {
    principal: String,
    creates: Arc<std::sync::Mutex<Vec<(String, String)>>>,
}

impl AdapterLifecycleRoute for RecordedLifecycle {
    fn bind(&self, principal: &rtdb_auth::Principal) -> Option<Box<dyn rtdb_adapter::LifecycleBackend>> {
        Some(Box::new(BoundLifecycle { principal: principal.user_id()?.to_owned(), creates: Arc::clone(&self.creates) }))
    }
}

#[async_trait::async_trait]
impl rtdb_adapter::LifecycleBackend for BoundLifecycle {
    async fn create(&self, request: proto::CreateRequest) -> Outcome<proto::Created> {
        self.creates.lock().unwrap().push((self.principal.clone(), request.name));
        Ok(proto::Created { database_id: TENANT.to_wire() })
    }
    async fn drop_database(&self, _: proto::DropRequest) -> Outcome<proto::Dropped> { unreachable!() }
    async fn fork(&self, _: proto::ForkRequest) -> Outcome<proto::Forked> { unreachable!() }
    async fn restore(&self, _: proto::RestoreRequest) -> Outcome<proto::RestoreDone> { unreachable!() }
}

#[tokio::test]
async fn a_create_relayed_through_the_lifecycle_route_reaches_the_backend_under_the_callers_principal() {
    let route = Arc::new(RecordedLifecycle::default());
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig { adapter_lifecycle: Some(route.clone()), ..Default::default() },
        &["tenant"],
    )
    .await;
    let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let request = client.request(stream::iter(adapter_request(
        "rtdb.adapter.v1.create",
        [proto::CreateRequest { name: "ledger".into(), retry_key: vec![7; 16].into(), window_micros: None }],
    )));
    let response: Vec<_> = client.client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
    let [_, reply] = response.as_slice() else { panic!("expected the schema and one Create reply") };
    let outcome = proto::CreateReply::decode(reply.app_metadata.clone()).unwrap().outcome.unwrap();
    assert_eq!(outcome, proto::create_reply::Outcome::Created(proto::Created { database_id: TENANT.to_wire() }));
    assert_eq!(*route.creates.lock().unwrap(), [("xtdb".to_owned(), "ledger".to_owned())]);
    running.stop().await;
}
