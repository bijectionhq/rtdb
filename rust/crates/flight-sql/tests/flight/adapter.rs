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
use rtdb_adapter_server::protocol::{
    DatabaseId, Outcome, Rows, SubmitResult, WriterBinding, decode_status_refusal, proto,
};
use rtdb_adapter_server::{AdapterHoldRoute, AdapterLifecycleRoute, AdapterRead, AdapterReadCall, AdapterRoute, AdapterServer, AdapterSubmitRoute, AdapterWriteCall};
use rtdb_flight_sql::FlightConfig;
use rtdb_native_api::admin::v1 as admin;
use rtdb_session::node_runtime::Database;
use rtdb_auth::SessionIdentity;
use {rtdb_value::coord::WriterEpoch, rtdb_budget::kernel::{DatabaseId as KernelDatabaseId}};
use tonic::Code;

use super::{Client, Running};

const TENANT: DatabaseId = DatabaseId([17; 16]);

#[derive(Debug)]
struct SurvivingRead;

#[async_trait::async_trait]
impl AdapterRoute<Database> for SurvivingRead {
    fn database_id(&self, _: &AdapterReadCall<Database>) -> DatabaseId {
        TENANT
    }

    async fn read(&self, call: &AdapterReadCall<Database>, request: proto::ReadRequest) -> Outcome<AdapterRead> {
        assert_eq!(call.database_id(), DatabaseId(super::support::database_id("tenant")));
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
        "rtdb.data.v1.read",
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

#[derive(Debug)]
struct NoScopeLookup;

#[async_trait::async_trait]
impl rtdb_auth::WorkloadScopeLookup for NoScopeLookup {
    async fn current(
        &self, _: &rtdb_auth::Principal, _: &str, _: [u8; 16],
    ) -> rtdb_value::error::Result<rtdb_auth::CurrentWorkloadScope> {
        panic!("a request missing its grant or epoch must be refused before the head lookup")
    }
}

#[tokio::test]
async fn managed_adapter_reads_and_submits_require_the_header_and_grant() {
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter: Some(Arc::new(AdapterServer {
                read: Some(Arc::new(SurvivingRead)),
                submit: Some(Arc::new(OrderedSubmit::default())),
                changes: Some(Arc::new(rtdb_adapter_server::NodeChanges)),
                workload_scope: Some(Arc::new(NoScopeLookup)),
                ..Default::default()
            })),
            ..Default::default()
        },
        &["tenant"],
    ).await;
    let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    for command in ["read", "submit", "changes"] {
        let frames = || adapter_request(&format!("rtdb.data.v1.{command}"), [proto::Empty {}]);
        let request = client.request(stream::iter(frames()));
        let missing_epoch = client.client.do_exchange(request).await.unwrap_err();
        assert_eq!(missing_epoch.code(), Code::InvalidArgument, "{command}");
        let decoded = decode_status_refusal(&missing_epoch).expect("header failure carries typed Refusal");
        assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
        assert!(matches!(decoded.reason, Some(proto::refusal::Reason::InvalidRequest(_))));

        let mut request = client.request(stream::iter(frames()));
        request.metadata_mut().insert(rtdb_native_api::flight::wire::WRITER_EPOCH_HEADER, "9".parse().unwrap());
        let missing_grant = client.client.do_exchange(request).await.unwrap_err();
        assert_eq!(missing_grant.code(), Code::PermissionDenied, "{command}");
        let decoded = decode_status_refusal(&missing_grant).expect("grant failure carries typed Refusal");
        assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
        assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Forbidden(_))));
    }
    running.stop().await;
}

#[tokio::test]
async fn adapter_read_returns_the_surviving_cut_on_its_authenticated_placement() {
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter: Some(Arc::new(AdapterServer { read: Some(Arc::new(SurvivingRead)), ..Default::default() })),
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
    assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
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
    let wrong_db = client.client.do_exchange(request).await.unwrap_err();
    assert_eq!(wrong_db.code(), Code::PermissionDenied);
    let decoded = decode_status_refusal(&wrong_db).expect("routing failure carries typed Refusal");
    assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Forbidden(_))));

    client.headers.remove("cookie");
    client
        .headers
        .insert("authorization", "Bearer unknown-session".parse().unwrap());
    let request = client.request(stream::iter(read_request()));
    let bad_session = client.client.do_exchange(request).await.unwrap_err();
    assert_eq!(bad_session.code(), Code::Unauthenticated);
    let decoded = decode_status_refusal(&bad_session).expect("auth failure carries typed Refusal");
    assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Unauthorized(_))));

    let bad_handshake = client.request(stream::iter([arrow_flight::HandshakeRequest::default()]));
    let handshake_err = client.client.handshake(bad_handshake).await.unwrap_err();
    assert_eq!(handshake_err.code(), Code::Unauthenticated);
    let decoded = decode_status_refusal(&handshake_err).expect("handshake failure carries typed Refusal");
    assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Unauthorized(_))));
    running.stop().await;
}

#[derive(Debug)]
struct HeldRead(std::sync::Mutex<Option<Arc<()>>>);

#[async_trait::async_trait]
impl AdapterRoute<Database> for HeldRead {
    fn database_id(&self, _: &AdapterReadCall<Database>) -> DatabaseId {
        TENANT
    }

    async fn read(&self, _: &AdapterReadCall<Database>, request: proto::ReadRequest) -> Outcome<AdapterRead> {
        use rtdb_unit_store::{HeldView, ReadLease, sealing::PlaintextView};
        let owner = self.0.lock().unwrap().take().unwrap();
        let held = HeldView::new(owner);
        let lease = Arc::new(ReadLease::until(
            (tokio::time::Instant::now() + std::time::Duration::from_secs(30)).into_std(),
            &rtdb_testkit::TestHostClock,
        ));
        let delivery = PlaintextView::new(rtdb_budget::memory::MemoryBudget::new(1 << 20), &rtdb_testkit::TestHostClock);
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
            register_version: rtdb_format::census::CensusRegister::ungrouped().version(),
            register_digest: Bytes::copy_from_slice(&rtdb_format::census::CensusRegister::ungrouped().digest()),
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
            adapter: Some(Arc::new(AdapterServer { read: Some(Arc::new(HeldRead(std::sync::Mutex::new(Some(owner))))), ..Default::default() })),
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
    let expected = rtdb_format::census::CensusRegister::ungrouped();
    assert_eq!(page.register_version, expected.version());
    assert_eq!(page.register_digest.as_ref(), &expected.digest());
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
    seal_kinds: Mutex<Vec<proto::SealKind>>,
}

#[async_trait::async_trait]
impl AdapterSubmitRoute<Database> for OrderedSubmit {
    async fn bind_writer(&self, call: &AdapterWriteCall<Database>) -> Outcome<WriterBinding> {
        assert_eq!(call.database_id(), DatabaseId(super::support::database_id("tenant")));
        assert_eq!(call.principal.user(), Some("xtdb"));
        self.bindings.fetch_add(1, Ordering::Relaxed);
        Ok(WriterBinding {
            database: TENANT,
            db_log: KernelDatabaseId([17; 32]),
            epoch: WriterEpoch(9),
        })
    }

    async fn submit(
        &self,
        call: &AdapterWriteCall<Database>,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        _: Rows,
    ) -> Outcome<SubmitResult> {
        assert_eq!(call.database_id(), DatabaseId(super::support::database_id("tenant")));
        assert_eq!(writer.epoch, WriterEpoch(9));
        let time = i64::from(request.retry_key[0]);
        self.submissions.lock().unwrap().push(time);
        self.seal_kinds.lock().unwrap().push(request.seal_evidence());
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
            adapter: Some(Arc::new(AdapterServer { submit: Some(submit.clone()), ..Default::default() })),
            ..Default::default()
        },
        &["tenant"],
    )
    .await;
    let mut client =
        Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let requests = || {
        rtdb_adapter_api::codec::encode_request_frames(
            rtdb_adapter_api::codec::Verb::Submit,
            [51i64, 52].map(|time| {
                (
                    proto::SubmitRequest {
                        database_id: TENANT.to_wire(),
                        retry_key: Bytes::from(vec![time as u8; 16]),
                        ..Default::default()
                    },
                    Rows::empty(),
                )
            }),
            &IpcWriteOptions::default(),
        )
        .unwrap()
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
    }
    assert_eq!(submit.bindings.load(Ordering::Relaxed), 1);
    assert_eq!(*submit.submissions.lock().unwrap(), [51, 52]);
    running.stop().await;
}

struct PoolRoute {
    writer: rtdb_flight_sql::ServerHandle,
    readers: Arc<rtdb_testkit::placed::TestCell>,
}

impl std::fmt::Debug for PoolRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolRoute").field("writer", &self.writer).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_adapter_server::AdapterIngress for PoolRoute {
    fn pool(&self) -> &str { "pool" }

    async fn reader(&self, name: &str, _: &rtdb_auth::Principal) -> rtdb_value::error::Result<Arc<dyn rtdb_session::AdapterAttachment>> {
        let id = name.strip_prefix("db-").unwrap().parse::<u8>().unwrap();
        let reader = self.readers.reader(uuid::Uuid::from_bytes([id; 16])).await;
        Ok(Arc::new(rtdb_session::serving::Attachment::new(
            rtdb_cell::database_handle::DatabaseHandle::open(reader), Arc::clone(&self.readers.memory),
        )))
    }

    async fn writer(&self, _: &str, _: &rtdb_auth::Principal, origin: rtdb_adapter_server::RequestOrigin, _: rtdb_adapter_server::WriterPurpose) -> rtdb_value::error::Result<rtdb_adapter_server::WriterTarget> {
        let (ingress, target) = tokio::io::duplex(16 << 10);
        self.writer.accept_pool_relay(Box::new(target), origin.certificate, origin.remote)?;
        Ok(rtdb_adapter_server::WriterTarget::Peer(Box::new(ingress)))
    }
}

#[tokio::test]
async fn pool_exchanges_route_many_databases_locally_and_relay_the_write() {
    use base64::Engine as _;
    use arrow_flight::flight_service_client::FlightServiceClient;
    use tonic::{Request, transport::Endpoint};

    let submit = Arc::new(OrderedSubmit::default());
    let writer = Running::start_with_placements(Some("secret"), FlightConfig {
        adapter: Some(Arc::new(AdapterServer { submit: Some(submit.clone()), ..Default::default() })),
        ..Default::default()
    }, &["tenant"]).await;
    let reader_ids = 1..=3;
    for id in reader_ids.clone() {
        writer.cell.create(uuid::Uuid::from_bytes([id; 16])).await;
    }
    let receiver = Running::start(Some("secret"), FlightConfig {
        adapter: Some(Arc::new(AdapterServer {
            ingress: Some(Arc::new(PoolRoute { writer: writer.server.clone(), readers: Arc::clone(&writer.cell) })),
            read: Some(Arc::new(rtdb_adapter_server::NodeRead)),
            submit: Some(Arc::new(rtdb_adapter_server::NodeSubmit)),
            ..Default::default()
        })),
        ..Default::default()
    }).await;
    let channel = Endpoint::from_shared(format!("http://{}", receiver.server.address())).unwrap().connect().await.unwrap();
    let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:secret");
    let request = |name: &str, frames: Vec<FlightData>| {
        let mut request = Request::new(stream::iter(frames));
        request.metadata_mut().insert("x-xtdb-database", name.parse().unwrap());
        request.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        request
    };
    let mut client = FlightServiceClient::new(channel);
    let reads = reader_ids.map(|id| {
        let mut client = client.clone();
        let request = request(&format!("db-{id}"), adapter_request("rtdb.data.v1.read", [proto::ReadRequest {
            database_id: Some(Bytes::from(vec![id; 16])), require_cut_evidence: true, ..Default::default()
        }]));
        async move {
            let reply: Vec<_> = client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
            let reply = proto::ReadReply::decode(reply[1].app_metadata.clone()).unwrap();
            assert_eq!(reply.database_id.as_ref(), &[id; 16]);
            let Some(proto::read_reply::Outcome::Page(page)) = reply.outcome else { panic!("expected local read") };
            let cut = page.cut.unwrap();
            assert_eq!(cut.database_id.as_ref(), &[id; 16]);
            assert_eq!(cut.position, 0);
            assert!(page.complete);
            assert!(matches!(page.evidence.unwrap().anchor, Some(proto::read_cut_evidence::Anchor::Genesis(_))));
        }
    });
    futures::future::join_all(reads).await;
    let write = request("tenant", adapter_request("rtdb.data.v1.submit", [proto::SubmitRequest {
        database_id: TENANT.to_wire(), retry_key: Bytes::from(vec![51; 16]),
        seal_evidence: proto::SealKind::Exact as i32, ..Default::default()
    }]));
    let reply: Vec<_> = client.do_exchange(write).await.unwrap().into_inner().try_collect().await.unwrap();
    let reply = proto::SubmitReply::decode(reply[1].app_metadata.clone()).unwrap();
    assert!(matches!(reply.outcome, Some(proto::submit_reply::Outcome::Validated(_))));
    assert_eq!(reply.database_id, TENANT.to_wire());
    assert_eq!(*submit.submissions.lock().unwrap(), [51]);
    assert_eq!(*submit.seal_kinds.lock().unwrap(), [proto::SealKind::Exact]);
    assert_eq!(receiver.server.status().sessions, 0);
    drop(client);
    receiver.stop().await;
    writer.stop().await;
}

#[derive(Debug)]
struct RecordedHold;

#[async_trait::async_trait]
impl AdapterHoldRoute<Database> for RecordedHold {
    fn database_id(&self, _: &AdapterWriteCall<Database>) -> DatabaseId {
        TENANT
    }

    async fn hold(&self, call: &AdapterWriteCall<Database>, request: rtdb_adapter_server::protocol::FeedHoldRequest) -> Outcome<proto::Cut> {
        assert_eq!(call.database_id(), DatabaseId(super::support::database_id("tenant")));
        Ok(proto::Cut { database_id: TENANT.to_wire(), position: request.after.0 + 1, time_micros: Some(request.until.0) })
    }

    async fn unhold(&self, _: &AdapterWriteCall<Database>, _: u64) -> Outcome<()> {
        panic!("this route only exercises Hold")
    }
}

async fn hold(client: &mut Client, request: proto::HoldRequest) -> proto::hold_reply::Outcome {
    let request = client.request(stream::iter(adapter_request(
        "rtdb.data.v1.hold",
        [request],
    )));
    let response: Vec<_> = client.client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
    let [_, reply] = response.as_slice() else { panic!("expected the schema and one Hold reply") };
    proto::HoldReply::decode(reply.app_metadata.clone()).unwrap().outcome.unwrap()
}

#[tokio::test]
async fn adapter_hold_is_served_by_its_registered_route_and_one_for_another_database_is_gone() {
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig { adapter: Some(Arc::new(AdapterServer { hold: Some(Arc::new(RecordedHold)), ..Default::default() })), ..Default::default() },
        &["tenant"],
    )
    .await;
    let mut client =
        Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let request = |database: DatabaseId| proto::HoldRequest { database_id: database.to_wire(), hold_id: 3, after: 4, until_micros: Some(99) };
    let proto::hold_reply::Outcome::Recorded(cut) = hold(&mut client, request(TENANT)).await else { panic!("expected a recorded hold") };
    assert_eq!(cut.position, 5);
    let proto::hold_reply::Outcome::Refusal(refusal) = hold(&mut client, request(DatabaseId([18; 16]))).await else { panic!("expected a refusal") };
    assert!(matches!(refusal.reason, Some(proto::refusal::Reason::Gone(_))));
    running.stop().await;
}

async fn unhold(client: &mut Client, database: DatabaseId, hold_id: u64) -> proto::unhold_reply::Outcome {
    let request = client.request(stream::iter(adapter_request(
        "rtdb.data.v1.unhold",
        [proto::UnholdRequest { database_id: database.to_wire(), hold_id }],
    )));
    let response: Vec<_> = client.client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
    let [_, reply] = response.as_slice() else { panic!("expected the schema and one Unhold reply") };
    let reply = proto::UnholdReply::decode(reply.app_metadata.clone()).unwrap();
    assert_eq!(reply.database_id, database.to_wire());
    reply.outcome.unwrap()
}

#[tokio::test]
async fn adapter_unhold_releases_only_the_callers_pin_and_a_second_release_succeeds() {
    use proto::unhold_reply::Outcome::{Refusal, Released};

    let running = Running::start_with_placements(None, FlightConfig {
        adapter: Some(Arc::new(AdapterServer { hold: Some(Arc::new(rtdb_adapter_server::NodeHold)), ..Default::default() })),
        ..Default::default()
    }, &["tenant"]).await;
    let mut owner = Client::connect_with_database(&running.server, Some("xtdb:"), Some("tenant")).await;
    let mut other = Client::connect_with_database(&running.server, Some("other:"), Some("tenant")).await;
    let serving = running.serving("tenant");
    let maintenance = serving.maintenance();
    let database = DatabaseId(running.database_id("tenant"));
    owner.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let first = maintenance.applied_head().await.unwrap().cut();
    let request = proto::HoldRequest {
        database_id: database.to_wire(), hold_id: 3, after: first.basis.position(),
        until_micros: Some(first.system_time.0 + 60_000_000),
    };
    let proto::hold_reply::Outcome::Recorded(recorded) = hold(&mut owner, request).await else { panic!("expected a recorded hold") };
    assert_eq!(maintenance.applied_head().await.unwrap().meta.pins().count(), 1);

    assert!(matches!(unhold(&mut owner, DatabaseId([18; 16]), 3).await,
        Refusal(proto::Refusal { reason: Some(proto::refusal::Reason::Gone(_)), .. })));
    assert_eq!(unhold(&mut other, database, 3).await, Released(proto::Empty {}));
    let held = maintenance.applied_head().await.unwrap();
    assert_eq!(held.meta.pins().count(), 1);
    assert_eq!(held.cut().basis.position(), recorded.position);

    assert_eq!(unhold(&mut owner, database, 3).await, Released(proto::Empty {}));
    let released = maintenance.applied_head().await.unwrap();
    assert_eq!(released.meta.pins().count(), 0);
    assert!(released.cut().basis.position() > recorded.position);
    assert_eq!(unhold(&mut owner, database, 3).await, Released(proto::Empty {}));
    assert_eq!(maintenance.applied_head().await.unwrap().cut(), released.cut());
    running.stop().await;
}

#[derive(Debug, Default)]
struct RecordedLifecycle {
    creates: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    deployments: Arc<std::sync::Mutex<Vec<String>>>,
}

struct BoundLifecycle {
    principal: String,
    creates: Arc<std::sync::Mutex<Vec<(String, String)>>>,
}

impl AdapterLifecycleRoute for RecordedLifecycle {
    fn bind(&self, principal: &rtdb_auth::Principal) -> Option<Box<dyn rtdb_adapter_server::protocol::LifecycleBackend>> {
        Some(Box::new(BoundLifecycle { principal: principal.user_id()?.to_owned(), creates: Arc::clone(&self.creates) }))
    }
}

fn created_scope() -> proto::ServingScope {
    proto::ServingScope::placed(proto::ScopeRef { database_id: TENANT.to_wire(), writer_epoch: 1 }, "p", "c")
}

fn created_birth() -> proto::BirthEvidence {
    use logkeeper_contract::{BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Lsn, Member, NodeId, PoolId, Predecessor, SegmentGenesis, Signer, Zone, chain_base, plain_root};
    use rtdb_log::{frame_header::{CreatedBirth, FrameBirth, FrameHeader, FrameKind, FrameOpening}, sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
    let signer = Signer::from_seed(&[7; 32]);
    let db = DbId(u128::from_be_bytes(TENANT.0));
    let members = (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("zone-{id}")).unwrap() }).collect();
    let genesis = SegmentGenesis {
        format: LOG_FORMAT,
        db: DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db },
        feed_key: FeedKey::for_database(db),
        writer: [1; 32],
        writer_node: NodeId(1),
        segment_key: signer.public_key(),
        base: Lsn(1),
        predecessor: Predecessor::Empty,
        members,
        masking_base: Lsn(0),
        nonce: 1,
    };
    let id = uuid::Uuid::from_bytes(TENANT.0);
    let opening = FrameOpening {
        header: FrameHeader {
            recorded_micros: 42,
            kind: FrameKind::Control,
            coordinates: Default::default(),
            digest: [3; 32],
            birth: Some(FrameBirth::Created(CreatedBirth { database: id, history: id, writer_epoch: 1 })),
            restore_digest: None,
        },
        record_leaf: [5; 32],
    };
    let root = plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
    let birth = SealedBirth::from_batch(SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, vec![opening]).unwrap()).unwrap();
    rtdb_adapter_server::protocol::seal_evidence::birth_evidence(&birth).unwrap()
}

fn admin_scope() -> admin::ServingScope {
    admin::ServingScope {
        r#ref: Some(admin::ScopeRef { database_id: TENANT.to_wire().to_vec(), writer_epoch: 1 }),
        pool: "p".into(), cell: "c".into(),
    }
}

const DROPPED_DEADLINE: i64 = 1_000_000 + 30 * 24 * 3600 * 1_000_000;

#[async_trait::async_trait]
impl rtdb_native_api::deployment::DeploymentLifecycle for RecordedLifecycle {
    async fn create_deployment(&self, request: admin::CreateDeploymentRequest) -> rtdb_value::error::Result<admin::Deployment> {
        self.deployments.lock().unwrap().push(format!("create {}", request.deployment));
        Ok(admin::Deployment { deployment: request.deployment, basis: None, database_id: request.database_id.unwrap_or_default(), scope: Some(admin_scope()) })
    }

    async fn delete_deployment(&self, request: admin::DeleteDeploymentRequest) -> rtdb_value::error::Result<admin::ErasureProof> {
        self.deployments.lock().unwrap().push(format!("delete {}", request.deployment));
        let dropped = proto::Dropped { database_id: TENANT.to_wire(), unreadable_by_micros: DROPPED_DEADLINE, caller_label: Some(bytes::Bytes::new()) };
        Ok(admin::ErasureProof { deployment: request.deployment, proof: dropped.encode_to_vec(), unreadable_by_micros: DROPPED_DEADLINE })
    }
}

#[derive(Debug)]
struct Administrators;

impl rtdb_native_api::deployment::DeploymentAdminAuthority<rtdb_auth::Principal> for Administrators {
    fn authorize(&self, principal: &rtdb_auth::Principal, action: rtdb_native_api::deployment::DeploymentAdminAction<'_>) -> rtdb_value::error::Result<()> {
        assert_eq!(principal.user_id(), Some("xtdb"));
        assert!(matches!(action,
            rtdb_native_api::deployment::DeploymentAdminAction::Create { deployment: "ledger" } | rtdb_native_api::deployment::DeploymentAdminAction::Delete { deployment: "ledger" }));
        Ok(())
    }
}

#[tokio::test]
async fn an_administrators_create_and_delete_reach_the_control_plane_through_the_lifecycle_route() {
    let route = Arc::new(RecordedLifecycle::default());
    let config = FlightConfig { deployment_lifecycle: Some(route.clone()), deployment_admin: Some(Arc::new(Administrators)), ..Default::default() };
    let running = Running::start_with_placements(Some("secret"), config, &["tenant"]).await;
    let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;

    let create = admin::CreateDeploymentRequest { deployment: "ledger".into(), database_id: Some(TENANT.to_wire().to_vec()) };
    let reply = client.action("rtdb.admin.v1.CreateDeployment", create.encode_to_vec().into()).await.unwrap();
    let deployment = admin::Deployment::decode(reply[0].body.clone()).unwrap();
    assert_eq!(deployment, admin::Deployment { deployment: "ledger".into(), basis: None, database_id: TENANT.to_wire().to_vec(), scope: Some(admin_scope()) });

    let zero = admin::CreateDeploymentRequest { deployment: "ledger".into(), database_id: Some(vec![0; 16]) };
    assert_eq!(client.action("rtdb.admin.v1.CreateDeployment", zero.encode_to_vec().into()).await.unwrap_err().code(), Code::InvalidArgument);

    let delete = admin::DeleteDeploymentRequest { deployment: "ledger".into() };
    let reply = client.action("rtdb.admin.v1.DeleteDeployment", delete.encode_to_vec().into()).await.unwrap();
    let proof = admin::ErasureProof::decode(reply[0].body.clone()).unwrap();
    assert_eq!(proof.unreadable_by_micros, DROPPED_DEADLINE);
    assert_eq!(proto::Dropped::decode(proof.proof.as_slice()).unwrap().unreadable_by_micros, DROPPED_DEADLINE);
    assert_eq!(*route.deployments.lock().unwrap(), ["create ledger", "delete ledger"]);
    running.stop().await;
}

#[tokio::test]
async fn a_deployment_create_without_a_lifecycle_route_is_unsupported() {
    let config = FlightConfig { deployment_admin: Some(Arc::new(Administrators)), ..Default::default() };
    let running = Running::start_with_placements(Some("secret"), config, &["tenant"]).await;
    let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let create = admin::CreateDeploymentRequest { deployment: "ledger".into(), database_id: None };
    let refused = client.action("rtdb.admin.v1.CreateDeployment", create.encode_to_vec().into()).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    running.stop().await;
}

#[async_trait::async_trait]
impl rtdb_adapter_server::protocol::LifecycleBackend for BoundLifecycle {
    async fn create(&self, request: proto::CreateRequest) -> Outcome<proto::Created> {
        self.creates.lock().unwrap().push((self.principal.clone(), request.name));
        Ok(proto::Created { database_id: TENANT.to_wire(), scope: Some(created_scope()), history_id: TENANT.to_wire(), birth: Some(created_birth()) })
    }
    async fn drop_database(&self, _: proto::DropRequest) -> Outcome<proto::Dropped> { unreachable!() }
    async fn fork(&self, _: proto::ForkRequest) -> Outcome<proto::Forked> { unreachable!() }
    async fn discard_fork(&self, _: proto::ForkRequest) -> Outcome<proto::ForkDiscarded> { unreachable!() }
    async fn attach(&self, _: proto::AttachRequest) -> Outcome<proto::Created> { unreachable!() }
    async fn restore(&self, _: proto::RestoreRequest) -> Outcome<proto::RestoreDone> { unreachable!() }
    async fn seal_terminal(&self, _: proto::SealTerminalRequest) -> Outcome<proto::TerminalSealed> { unreachable!() }
    async fn bind_source(&self, _: proto::BindSourceRequest) -> Outcome<proto::SourceBound> { unreachable!() }
    async fn unbind_source(&self, _: proto::UnbindSourceRequest) -> Outcome<proto::SourceUnbound> { unreachable!() }
    async fn suspend(&self, _: proto::SuspendRequest) -> Outcome<proto::SuspensionReceipt> { unreachable!() }
    async fn read_suspension(&self, _: proto::ReadSuspensionRequest) -> Outcome<rtdb_adapter_server::protocol::SuspensionRead> { unreachable!() }
    async fn resume(&self, _: proto::ResumeRequest) -> Outcome<proto::ResumptionReceipt> { unreachable!() }
}

#[tokio::test]
async fn a_create_relayed_through_the_lifecycle_route_reaches_the_backend_under_the_callers_principal() {
    let route = Arc::new(RecordedLifecycle::default());
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter: Some(Arc::new(AdapterServer {
                read: Some(Arc::new(rtdb_adapter_server::NodeRead)),
                lifecycle: Some(route.clone()),
                ..Default::default()
            })),
            ..Default::default()
        },
        &["tenant"],
    )
    .await;
    let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let request = client.request(stream::iter(adapter_request(
        "rtdb.cell.v1.create",
        [proto::CreateRequest { name: "ledger".into(), retry_key: vec![7; 16].into(), database_id: TENANT.to_wire(), history_id: TENANT.to_wire(), ..Default::default() }],
    )));
    let response: Vec<_> = client.client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
    let [_, reply] = response.as_slice() else { panic!("expected the schema and one Create reply") };
    let outcome = proto::CreateReply::decode(reply.app_metadata.clone()).unwrap().outcome.unwrap();
    assert_eq!(outcome, proto::create_reply::Outcome::Created(proto::Created { database_id: TENANT.to_wire(), scope: Some(created_scope()), history_id: TENANT.to_wire(), birth: Some(created_birth()) }));
    assert_eq!(*route.creates.lock().unwrap(), [("xtdb".to_owned(), "ledger".to_owned())]);
    running.stop().await;
}

mod writer_scope {
    use super::*;
    use std::time::Duration;
    use proto::{changes_reply, read_reply, refusal::{Gone, Reason, WriterEpochStale}};
    use rtdb_adapter_server::{NodeChanges, NodeRead};
    use rtdb_native_api::flight::wire::WRITER_EPOCH_HEADER;
    use rtdb_session::node_runtime::NodeOptions;
    use rtdb_session::{feeds::{AdapterReadDelivery, AdapterReadGrant}};
    use rtdb_cell::PlacementAt;
    use rtdb_session::serving::Attachment;
    use rtdb_store::PutOutcome;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_store::directory::{Cell, Db, registers::{suspension::{Resume, ScopeRef, Suspension, SuspensionRecord}, terminal::TerminalCut}};
    use rtdb_cell::registers::{Registers};
    use rtdb_testkit::placed::TestCell;
    use rtdb_value::timestamp::Timestamp;
    use tokio::sync::Notify;
    use uuid::Uuid;

    const DATABASE: Uuid = Uuid::from_bytes(TENANT.0);

    #[derive(Debug, Default)]
    struct DelayedRead {
        ready: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl AdapterRoute<Database> for DelayedRead {
        async fn read(&self, call: &AdapterReadCall<Database>, request: proto::ReadRequest) -> Outcome<AdapterRead> {
            let mut read = NodeRead.read(call, request).await?;
            let ready = self.ready.clone();
            let release = self.release.clone();
            read.chunks = read.chunks.then(move |chunk| {
                let ready = ready.clone();
                let release = release.clone();
                async move {
                    ready.notify_one();
                    release.notified().await;
                    chunk
                }
            }).boxed();
            Ok(read)
        }
    }

    #[derive(Debug, Default)]
    struct DelayedGrant {
        ready: Arc<Notify>,
        release: Arc<Notify>,
    }

    struct PausedDelivery {
        grant: Arc<dyn AdapterReadDelivery>,
        ready: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl AdapterReadDelivery for PausedDelivery {
        async fn grant(&self, cancellation: &tokio_util::sync::CancellationToken) -> rtdb_value::error::Result<AdapterReadGrant> {
            let grant = self.grant.grant(cancellation).await?;
            self.ready.notify_one();
            self.release.notified().await;
            Ok(grant)
        }
    }

    #[async_trait::async_trait]
    impl AdapterRoute<Database> for DelayedGrant {
        async fn read(&self, call: &AdapterReadCall<Database>, request: proto::ReadRequest) -> Outcome<AdapterRead> {
            let read = NodeRead.read(call, request).await?;
            Ok(AdapterRead { delivery: Arc::new(PausedDelivery {
                grant: read.delivery, ready: self.ready.clone(), release: self.release.clone(),
            }), chunks: read.chunks })
        }
    }

    async fn start(read: Arc<dyn AdapterRoute<Database>>, cell: &TestCell, registers: &Registers) -> (Running, u64, Arc<Attachment>) {
        let running = Running::start_with_options(
            Some("secret"),
            FlightConfig {
                adapter: Some(Arc::new(AdapterServer { read: Some(read), changes: Some(Arc::new(NodeChanges)), ..Default::default() })),
                ..Default::default()
            },
            &[],
            None,
            NodeOptions::default(),
        ).await;
        cell.create(DATABASE).await;
        let logs = cell.logs().with_storage(cell.storage().clone().with_directory_registers(registers.shared().clone()));
        let writer = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(logs.writer(DATABASE, 1).await.unwrap()), Arc::clone(&cell.memory)));
        let epoch = writer.local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_placed_open().unwrap().unwrap();
        running.node.attach_multi(
            "tenant".into(),
            Arc::clone(&writer),
            PlacementAt { database: DATABASE, version: epoch, segment: 1 },
            permit,
        ).await.unwrap();
        (running, epoch, writer)
    }

    fn scope(epoch: u64) -> Option<proto::ServingScope> {
        Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: TENANT.to_wire(), writer_epoch: epoch }, "pool", "cell",
        ))
    }

    async fn scoped_exchange(client: &mut Client, epoch: u64, command: &str, body: impl Message) -> Bytes {
        let mut request = client.request(stream::iter(adapter_request(command, [body])));
        request.metadata_mut().insert(WRITER_EPOCH_HEADER, epoch.to_string().parse().unwrap());
        let frames: Vec<_> = client.client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
        let [_, reply] = frames.as_slice() else { panic!("expected the schema and one reply") };
        reply.app_metadata.clone()
    }

    fn read() -> proto::ReadRequest {
        proto::ReadRequest { database_id: Some(TENANT.to_wire()), ..Default::default() }
    }

    fn read_outcome(reply: Bytes) -> read_reply::Outcome {
        proto::ReadReply::decode(reply).unwrap().outcome.unwrap()
    }

    #[tokio::test]
    async fn writer_epoch_mismatch_refuses_reads_retained_reads_range_batches_and_changes() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (running, epoch, _) = start(Arc::new(NodeRead), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let table = proto::Table { schema: "public".into(), name: "rows".into() };
        let range = |start: &'static [u8]| proto::ReadRange {
            range: Some(proto::KeyRange { table: Some(table.clone()), start: Bytes::from_static(start), end: None }),
            ..Default::default()
        };
        let stale = Reason::WriterEpochStale(WriterEpochStale { current_scope: scope(epoch) });
        for request in [
            read(),
            proto::ReadRequest { at: Some(0), require_cut_evidence: true, ..read() },
            proto::ReadRequest { stream_all: true, ranges: vec![range(b"a"), range(b"b")], ..read() },
        ] {
            let reply = scoped_exchange(&mut client, epoch + 1, "rtdb.data.v1.read", request).await;
            assert!(matches!(read_outcome(reply), read_reply::Outcome::Refusal(refused) if refused.reason == Some(stale.clone())));
        }

        let request = proto::ChangesRequest {
            database_id: TENANT.to_wire(),
            table: Some(table),
            projection: proto::ChangeProjection::Full.into(),
            ..Default::default()
        };
        let reply = scoped_exchange(&mut client, epoch + 1, "rtdb.data.v1.changes", request).await;
        let reply = proto::ChangesReply::decode(reply).unwrap();
        assert!(matches!(reply.outcome, Some(changes_reply::Outcome::Refusal(refused)) if refused.reason == Some(stale)));
        let matching = scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", read()).await;
        assert!(matches!(read_outcome(matching), read_reply::Outcome::Page(_)));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_read_delayed_past_writer_retirement_returns_gone_without_a_page() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedRead::default());
        let (running, epoch, _) = start(delay.clone(), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", read()).await
        });
        delay.ready.notified().await;
        let successor = cell.writer(DATABASE, 2).await;
        let successor_epoch = cell.logs().head(DATABASE).await.unwrap().version.0;
        assert!(successor_epoch > epoch);
        let db = Db(DATABASE);
        let cut = TerminalCut { position: 0, time_micros: None };
        let suspension = Suspension {
            scope: ScopeRef { database_id: db, writer_epoch: epoch }, retry_key: vec![1; 16],
            fence: cut, fence_head_version: epoch, frame_digest: None, sealed: None,
        };
        let resumed = SuspensionRecord::Resumed {
            resume: Resume { suspension, retry_key: vec![2; 16], resumed: cut, sealed: None },
            successor_epoch, retired_through: epoch,
        };
        assert!(matches!(registers.shared().suspensions().put_suspension(&Cell::new("cell"), db, None, &resumed).await.unwrap(), PutOutcome::Applied(_)));
        delay.release.notify_one();
        let reply = read_outcome(pending.await.unwrap());
        let read_reply::Outcome::Refusal(refused) = reply else { panic!("a retired epoch must never serve a page: {reply:?}") };
        assert_eq!(refused.reason, Some(Reason::Gone(Gone { current_scope: scope(successor_epoch), ..Default::default() })));
        drop(successor);
        running.stop().await;
    }

    #[tokio::test]
    async fn a_successor_fencing_before_the_final_scope_check_refuses_the_captured_read() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedRead::default());
        let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
        writer.maintenance().witness_beacon().await.unwrap();
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", read()).await
        });
        delay.ready.notified().await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(log.limits.unwrap().quiet_ms)).await;
        tokio::time::resume();
        let successor = cell.writer(DATABASE, 2).await;
        let successor_epoch = log.head().await.unwrap().version.0;
        let db = Db(DATABASE);
        let cut = TerminalCut { position: 0, time_micros: None };
        let suspension = Suspension {
            scope: ScopeRef { database_id: db, writer_epoch: epoch }, retry_key: vec![1; 16],
            fence: cut, fence_head_version: epoch, frame_digest: None, sealed: None,
        };
        let resumed = SuspensionRecord::Resumed {
            resume: Resume { suspension, retry_key: vec![2; 16], resumed: cut, sealed: None },
            successor_epoch, retired_through: epoch,
        };
        assert!(matches!(registers.shared().suspensions().put_suspension(&Cell::new("cell"), db, None, &resumed).await.unwrap(), PutOutcome::Applied(_)));
        delay.release.notify_one();
        let reply = read_outcome(pending.await.unwrap());
        let read_reply::Outcome::Refusal(refused) = reply else { panic!("a successor fenced the read's epoch: {reply:?}") };
        assert_eq!(refused.reason, Some(Reason::Gone(Gone { current_scope: scope(successor_epoch), ..Default::default() })));
        drop(successor);
        running.stop().await;
    }

    #[tokio::test]
    async fn a_read_valid_at_its_final_scope_check_hands_off_after_a_successor_fence() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedGrant::default());
        let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
        writer.maintenance().witness_beacon().await.unwrap();
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", read()).await
        });
        delay.ready.notified().await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(log.limits.unwrap().quiet_ms)).await;
        tokio::time::resume();
        let successor = cell.writer(DATABASE, 2).await;
        assert!(log.head().await.unwrap().version.0 > epoch);
        assert!(writer.handle().adapter_scope(epoch, None).await.is_err());
        delay.release.notify_one();
        assert!(matches!(read_outcome(pending.await.unwrap()), read_reply::Outcome::Page(_)));
        drop(successor);
        running.stop().await;
    }

    #[tokio::test]
    async fn a_suspend_during_a_scoped_read_refuses_delivery_on_the_same_segment() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedRead::default());
        let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", read()).await
        });
        delay.ready.notified().await;
        writer.maintenance().witness_beacon().await.unwrap();
        let db = Db(DATABASE);
        let suspending = SuspensionRecord::Suspending {
            scope: ScopeRef { database_id: db, writer_epoch: epoch }, retry_key: vec![1; 16], retired_through: 0,
        };
        assert!(matches!(registers.shared().suspensions().put_suspension(&Cell::new("cell"), db, None, &suspending).await.unwrap(), PutOutcome::Applied(_)));
        delay.release.notify_one();
        let reply = read_outcome(pending.await.unwrap());
        assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::Suspended(_)))));
        running.stop().await;
    }
}

mod erase {
    use std::sync::Arc;

    use futures::{TryStreamExt, stream};
    use prost::Message;
    use rtdb_adapter_server::protocol::proto::{self, erase_id, erase_reply, erase_request, refusal::Reason};
    use rtdb_adapter_server::{AdapterServer, NodeErase};
    use rtdb_flight_sql::FlightConfig;
    use rtdb_session::node_runtime::NodeOptions;
    use rtdb_cell::PlacementAt;
    use rtdb_session::serving::Attachment;
    use rtdb_session::cut::{QuerySource, Reads};
    use rtdb_testkit::placed::TestCell;
    use rtdb_tx::transact::{Cell as TxCell, Declaration, Op, Row, Transact, Window};
    use {rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value}, rtdb_log::selection::At};
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::super::{Client, Running};
    use super::adapter_request;

    const DATABASE: Uuid = Uuid::from_u128(0x5254_4442_4552_4153);

    fn table(name: &str) -> TableRef {
        TableRef::new("public", name)
    }

    fn request(key: u8, ops: Vec<Op>) -> Transact {
        Transact {
            custody_request_digest: None,
            request_memory: None, anchor: Default::default(),
            key: vec![key; 16],
            require: vec![],
            window: Window::default(),
            guards: vec![],
            ops,
            otherwise: vec![],
            requires: vec![],
        }
    }

    fn put(name: &str, ids: &[EntityId]) -> Op {
        let rows = ids.iter().map(|id| Row {
            id: id.clone(),
            valid: None,
            custody_group: None,
            protected_columns: Vec::new(),
            custody_payload: None,
            cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8("held".into())))]),
        }).collect();
        Op::Put { table: table(name), rows, if_absent: false }
    }

    fn erasable(name: &str) -> Op {
        Op::Declare { table: table(name), change: Declaration::Erasable }
    }

    fn erase(retry: u8, name: &str, selector: erase_request::Selector) -> proto::EraseRequest {
        proto::EraseRequest {
            table: Some(proto::Table { schema: "public".into(), name: name.into() }),
            retry_key: vec![retry; 16].into(),
            permit_digest: vec![7; 32].into(),
            selector: Some(selector),
            scope: proto::EraseReach::IssuerAndDescendants.into(),
            database_id: DATABASE.as_bytes().to_vec().into(),
            expected_head: None,
        }
    }

    async fn send(client: &mut Client, request: proto::EraseRequest) -> erase_reply::Outcome {
        let frames = adapter_request("rtdb.data.v1.erase", [request]);
        let response: Vec<_> = client.client.do_exchange(client.request(stream::iter(frames))).await.unwrap()
            .into_inner().try_collect().await.unwrap();
        let [_, reply] = response.as_slice() else { panic!("expected the schema and one Erase reply") };
        proto::EraseReply::decode(reply.app_metadata.clone()).unwrap().outcome.unwrap()
    }

    /// The ids of `ids` that read in `name` at `at` through the node's served driver, and how many rows `name` holds.
    async fn visible(running: &Running, name: &str, at: At, ids: &[EntityId]) -> (Vec<EntityId>, u64) {
        let database = running.node.catalog().database("tenant").unwrap();
        let driver = database.serving();
        let files = driver.files();
        let source = QuerySource::new(at, Reads::Tables(vec![table(name)]));
        let view = driver.query().open(source, false, Timestamp(10), &CancellationToken::new()).await.unwrap();
        let (rows, total) = rtdb_testkit::visible_rows::visible_rows(view.snapshot.engine_read(), view.cut, files.engine_files(), &table(name), ids).await.unwrap();
        (rows.into_iter().map(|(id, _)| id).collect(), total)
    }

    #[tokio::test]
    async fn an_adapter_erase_over_flight_leaves_typed_and_string_ids_absent_at_every_cut_and_the_audit_finds_none() {
        let running = Running::start_with_options(
            Some("secret"),
            FlightConfig { adapter: Some(Arc::new(AdapterServer { erase: Some(Arc::new(NodeErase)), ..Default::default() })), ..Default::default() },
            &[],
            None,
            NodeOptions::default(),
        ).await;
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let serving = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(cell.writer(DATABASE, 1).await), Arc::clone(&cell.memory)));
        let permit = running.node.try_reserve_placed_open().unwrap().unwrap();
        running.node.attach_multi(
            "tenant".into(),
            Arc::clone(&serving),
            PlacementAt { database: DATABASE, version: 1, segment: 1 },
            permit,
        ).await.unwrap();

        let integers = [1, 2, 3].map(EntityId::Integer);
        let strings = ["sa", "sb", "sc"].map(|id| EntityId::String(id.into()));
        let (integer_kept, string_kept) = (EntityId::Integer(4), EntityId::String("z".into()));
        let written = serving.handle().transact(request(1, vec![
            put("ints", &[&integers[..], &[integer_kept.clone()]].concat()),
            put("strs", &[&strings[..], &[string_kept.clone()]].concat()),
            erasable("ints"),
            erasable("strs"),
        ]).into()).await.unwrap();

        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let ids = integers.iter().map(|id| {
            let EntityId::Integer(id) = id else { unreachable!() };
            proto::EraseId { id: Some(erase_id::Id::Integer(*id)) }
        }).collect();
        let erase_ints = erase(9, "ints", erase_request::Selector::Keys(proto::EraseKeys { keys: vec![], ids }));
        let erase_ints_cut = match send(&mut client, erase_ints).await {
            erase_reply::Outcome::Recorded(recorded) => {
                assert_eq!((recorded.resolved, recorded.unmatched.len()), (3, 0), "{recorded:?}");
                let anchor = recorded.evidence.as_ref().and_then(|evidence| evidence.anchor.as_ref());
                assert!(matches!(anchor, Some(proto::read_cut_evidence::Anchor::Record(record)) if record.frame_digest.len() == 32),
                    "a recorded erase names its cut's frame: {recorded:?}");
                recorded.cut.unwrap()
            }
            refused => panic!("an erase of integer ids by typed key is recorded: {refused:?}"),
        };

        let range = |start: &[u8], end: &[u8]| proto::ByteRange { start: start.to_vec().into(), end: Some(end.to_vec().into()) };
        let predicate = |ranges| erase_request::Selector::Predicate(proto::ErasePredicate { ranges });
        match send(&mut client, erase(10, "ints", predicate(vec![range(b"", &[0xff])]))).await {
            erase_reply::Outcome::Recorded(recorded) => assert_eq!(recorded.resolved, 0, "{recorded:?}"),
            other => panic!("a key range names string and binary ids, so it names no integer id: {other:?}"),
        }

        let erase_strs_cut = match send(&mut client, erase(11, "strs", predicate(vec![range(b"s", b"t")]))).await {
            erase_reply::Outcome::Recorded(recorded) => {
                assert_eq!((recorded.resolved, recorded.unmatched.len()), (3, 0), "{recorded:?}");
                recorded.cut.unwrap()
            }
            refused => panic!("a predicate over string ids is recorded: {refused:?}"),
        };
        assert!(erase_strs_cut.position > erase_ints_cut.position);

        let check = async |when: &str| {
            let basis = |position| rtdb_value::coord::Cut::new(*DATABASE.as_bytes(), position);
            for at in [
                At::Exactly(written.basis),
                At::Exactly(basis(erase_ints_cut.position)),
                At::Exactly(basis(erase_strs_cut.position)),
                At::Latest,
            ] {
                for (name, erased, kept) in [("ints", &integers, &integer_kept), ("strs", &strings, &string_kept)] {
                    let probe = [&erased[..], &[kept.clone()]].concat();
                    assert_eq!(visible(&running, name, at, &probe).await, (vec![kept.clone()], 1), "{when}: {name} at {at:?}");
                }
            }
        };
        check("before the erase job").await;

        serving.maintenance().retained_root(None).await.unwrap();
        let outcomes = cell.collector().run_erasures(DATABASE).await.unwrap();
        assert_eq!(outcomes.len(), 2, "{outcomes:?}");
        for outcome in outcomes.values() {
            assert!(outcome.audit == Some(Default::default()), "{outcome:?}");
        }
        check("after the erase job").await;

        running.stop().await;
    }

    #[tokio::test]
    async fn while_suspended_a_call_naming_the_writer_epoch_is_suspended_and_an_erase_under_the_erase_authority_is_recorded() {
        use rtdb_store::directory::Db;
        use rtdb_store::directory::registers::suspension::{ScopeRef, WriterAdmission};
        use rtdb_store::directory::registers::terminal::TerminalCut;

        let running = Running::start_with_options(
            Some("secret"),
            FlightConfig { adapter: Some(Arc::new(AdapterServer { erase: Some(Arc::new(NodeErase)), ..Default::default() })), ..Default::default() },
            &[],
            None,
            NodeOptions::default(),
        ).await;
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let serving = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(cell.writer(DATABASE, 1).await), Arc::clone(&cell.memory)));
        let permit = running.node.try_reserve_placed_open().unwrap().unwrap();
        running.node.attach_multi(
            "tenant".into(),
            Arc::clone(&serving),
            PlacementAt { database: DATABASE, version: 1, segment: 1 },
            permit,
        ).await.unwrap();
        let ids = [1, 2].map(EntityId::Integer);
        let written = serving.handle().transact(request(1, vec![put("ints", &ids), erasable("ints")]).into()).await.unwrap();
        let fence = written.basis.position();
        serving.maintenance().admit_writes(WriterAdmission::Suspended {
            scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 },
            fence: Some(TerminalCut { position: fence, time_micros: None }),
            retired_through: 0,
        }).await.unwrap();
        let keys = |id: i64| erase_request::Selector::Keys(proto::EraseKeys {
            keys: vec![], ids: vec![proto::EraseId { id: Some(erase_id::Id::Integer(id)) }],
        });

        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let mut bound = client.request(stream::iter(adapter_request("rtdb.data.v1.erase", [erase(9, "ints", keys(1))])));
        bound.metadata_mut().insert(rtdb_native_api::flight::wire::WRITER_EPOCH_HEADER, "1".parse().unwrap());
        let response: Vec<_> = client.client.do_exchange(bound).await.unwrap().into_inner().try_collect().await.unwrap();
        let [_, reply] = response.as_slice() else { panic!("expected the schema and one Erase reply") };
        match proto::EraseReply::decode(reply.app_metadata.clone()).unwrap().outcome.unwrap() {
            erase_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::Suspended(suspended)), .. }) => {
                assert_eq!(suspended.scope.and_then(|scope| scope.r#ref).map(|reference| reference.writer_epoch), Some(1));
                assert_eq!(suspended.fence_cut.map(|cut| cut.position), Some(fence));
            }
            other => panic!("an erase the suspended serving epoch sends is its output, and is refused: {other:?}"),
        }

        match send(&mut client, erase(10, "ints", keys(1))).await {
            erase_reply::Outcome::Recorded(recorded) => {
                assert!(recorded.cut.as_ref().is_some_and(|cut| cut.position > fence), "the erase moves the head past the fence");
                let sealed = recorded.evidence.as_ref().and_then(|evidence| evidence.sealed.as_ref());
                assert!(sealed.is_some_and(|sealed| sealed.kind() == proto::SealKind::Exact && !sealed.genesis.is_empty()),
                    "an erase while suspended carries its own exact seal: {recorded:?}");
            }
            refused => panic!("an erase under the erase authority is never blocked by a suspension: {refused:?}"),
        }
        let (read, _) = visible(&running, "ints", At::Latest, &ids).await;
        assert_eq!(read, vec![ids[1].clone()], "a read that names no writer epoch is served while suspended");
        running.stop().await;
    }
}
