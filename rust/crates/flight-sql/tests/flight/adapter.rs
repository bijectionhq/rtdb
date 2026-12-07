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
use rtdb_cell_api::protocol::{
    DatabaseId, Outcome, Rows, SubmitResult, WriterBinding, decode_status_refusal, proto,
};
use rtdb_cell_api::AdapterLifecycleRoute;
use rtdb_data_api::{AdapterHoldRoute, AdapterRead, AdapterReadCall, AdapterRoute, AdapterServer, AdapterSubmitRoute, AdapterWriteCall};
use rtdb_flight_sql::FlightConfig;
use rtdb_native_api::admin::v1 as admin;
use rtdb_session::node_runtime::Database;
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
        assert_eq!(call.principal.user_id(), Some("xtdb"));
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
struct NoRootLookup;

#[async_trait::async_trait]
impl rtdb_auth::TrustRootLookup for NoRootLookup {
    async fn roots_for(
        &self, _: &str, _: &str, _: u64,
    ) -> rtdb_value::error::Result<Arc<rtdb_trust::trust_roots::TrustRootFreshness>> {
        panic!("a capability chain on an anonymous connection must be refused before looking up trust roots")
    }
}

#[tokio::test]
async fn capability_chain_on_anonymous_connection_is_refused_before_root_lookup() {
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter: Some(Arc::new(AdapterServer {
                read: Some(Arc::new(SurvivingRead)),
                trust_roots: Some(Arc::new(NoRootLookup)),
                ..Default::default()
            })),
            trust_roots: Some(Arc::new(NoRootLookup)),
            ..Default::default()
        },
        &["tenant"],
    ).await;
    let mut client = Client::connect_with_database(&running.server, None, Some("tenant")).await;
    let mut request = client.request(stream::iter(adapter_request("rtdb.data.v1.read", [proto::Empty {}])));
    request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, "not-a-chain".parse().unwrap());
    let err = client.client.do_exchange(request).await.unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);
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
        use rtdb_unit_store::{HeldView, ReadLease, delivery::PlaintextView};
        let owner = self.0.lock().unwrap().take().unwrap();
        let held = HeldView::new(owner);
        let monotonic = rtdb_effects::system::monotonic();
        let lease = Arc::new(ReadLease::until(
            monotonic.now().saturating_add(std::time::Duration::from_secs(30)),
            Arc::clone(&monotonic),
        ));
        let delivery = PlaintextView::new(rtdb_budget::memory::MemoryBudget::new(1 << 20), monotonic, Some(rtdb_effects::system::wall()));
        delivery.track_protected_cut(held, lease).unwrap();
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
            chunks: stream::once(async move { Ok(page) }).boxed(),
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
        assert_eq!(call.principal.user_id(), Some("xtdb"));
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
        _: usize,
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
impl rtdb_data_api::AdapterIngress for PoolRoute {
    fn pool(&self) -> &str { "pool" }

    async fn reader(&self, name: &str, _: &rtdb_auth::Principal) -> rtdb_value::error::Result<Arc<dyn rtdb_session::AdapterAttachment>> {
        let id = name.strip_prefix("db-").unwrap().parse::<u8>().unwrap();
        let reader = self.readers.reader(uuid::Uuid::from_bytes([id; 16])).await;
        Ok(Arc::new(rtdb_session::serving::Attachment::new(
            rtdb_cell::database_handle::DatabaseHandle::open(reader), Arc::clone(&self.readers.memory),
        )))
    }

    async fn writer(&self, _: &str, _: &rtdb_auth::Principal, origin: rtdb_data_api::RequestOrigin, _: rtdb_data_api::WriterPurpose) -> rtdb_value::error::Result<rtdb_data_api::WriterTarget> {
        let (ingress, target) = tokio::io::duplex(16 << 10);
        self.writer.accept_pool_relay(Box::new(target), origin.proof, origin.remote)?;
        Ok(rtdb_data_api::WriterTarget::Peer(Box::new(ingress)))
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
            read: Some(Arc::new(rtdb_data_api::NodeRead)),
            submit: Some(Arc::new(rtdb_data_api::NodeSubmit)),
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

    async fn hold(&self, call: &AdapterWriteCall<Database>, request: rtdb_cell_api::protocol::FeedHoldRequest) -> Outcome<proto::Cut> {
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
        adapter: Some(Arc::new(AdapterServer { hold: Some(Arc::new(rtdb_data_api::NodeHold)), ..Default::default() })),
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
    fn bind(&self, principal: &rtdb_auth::Principal) -> Option<Box<dyn rtdb_cell_api::protocol::LifecycleBackend>> {
        Some(Box::new(BoundLifecycle { principal: principal.user_id()?.to_owned(), creates: Arc::clone(&self.creates) }))
    }
}

fn created_scope() -> proto::ServingScope {
    proto::ServingScope::placed(proto::ScopeRef { database_id: TENANT.to_wire(), writer_epoch: 1 }, "p", "c")
}

fn created_birth() -> proto::BirthEvidence {
    use logkeeper_contract::{BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Lsn, Member, NodeId, PoolId, Predecessor, SegmentGenesis, Signer, Zone, chain_base, plain_root};
    use rtdb_history::lineage::Birth;
    use rtdb_value::coord::WriterEpoch;
    use rtdb_log::{frame_header::{FrameHeader, FrameOpening}, sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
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
        header: FrameHeader::Genesis {
            coordinates: Default::default(),
            digest: [3; 32],
            birth: Birth::Created { database: id.into(), writer_epoch: WriterEpoch(1) },
        },
        record_leaf: [5; 32],
    };
    let root = plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
    let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
    let birth = SealedBirth::from_batch(SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, vec![opening]).unwrap()).unwrap();
    rtdb_cell_api::protocol::seal_evidence::birth_evidence(&birth).unwrap()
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
async fn deployment_admin_actions_are_not_served_on_flight_sql() {
    let running = Running::start_with_placements(Some("secret"), FlightConfig::default(), &["tenant"]).await;
    let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let create = admin::CreateDeploymentRequest { deployment: "ledger".into(), database_id: None };
    let refused = client.action("rtdb.admin.v1.CreateDeployment", create.encode_to_vec().into()).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    running.stop().await;
}

#[async_trait::async_trait]
impl rtdb_cell_api::protocol::LifecycleBackend for BoundLifecycle {
    async fn create(&self, request: proto::CreateRequest) -> Outcome<proto::Created> {
        self.creates.lock().unwrap().push((self.principal.clone(), request.name));
        Ok(proto::Created { database_id: TENANT.to_wire(), scope: Some(created_scope()), birth: Some(created_birth()) })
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
    async fn read_suspension(&self, _: proto::ReadSuspensionRequest) -> Outcome<rtdb_cell_api::protocol::SuspensionRead> { unreachable!() }
    async fn resume(&self, _: proto::ResumeRequest) -> Outcome<proto::ResumptionReceipt> { unreachable!() }
}

#[tokio::test]
async fn a_create_relayed_through_the_lifecycle_route_reaches_the_backend_under_the_callers_principal() {
    let route = Arc::new(RecordedLifecycle::default());
    let running = Running::start_with_placements(
        Some("secret"),
        FlightConfig {
            adapter: Some(Arc::new(AdapterServer {
                read: Some(Arc::new(rtdb_data_api::NodeRead)),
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
        [proto::CreateRequest { name: "ledger".into(), retry_key: vec![7; 16].into(), database_id: TENANT.to_wire(), ..Default::default() }],
    )));
    let response: Vec<_> = client.client.do_exchange(request).await.unwrap().into_inner().try_collect().await.unwrap();
    let [_, reply] = response.as_slice() else { panic!("expected the schema and one Create reply") };
    let outcome = proto::CreateReply::decode(reply.app_metadata.clone()).unwrap().outcome.unwrap();
    assert_eq!(outcome, proto::create_reply::Outcome::Created(proto::Created { database_id: TENANT.to_wire(), scope: Some(created_scope()), birth: Some(created_birth()) }));
    assert_eq!(*route.creates.lock().unwrap(), [("xtdb".to_owned(), "ledger".to_owned())]);
    running.stop().await;
}

mod writer_scope {
    use super::*;
    use std::time::Duration;
    use proto::{changes_reply, read_reply, refusal::{Gone, Reason, WriterEpochStale}};
    use rtdb_cell_api::protocol::{ChangePoll, RowChangeResponse};
    use rtdb_data_api::{AdapterChangesRoute, NodeChanges, NodeRead};
    use rtdb_session::feeds::retained_changes::feed::{Poll, Wait};
    use rtdb_native_api::flight::wire::WRITER_EPOCH_HEADER;
    use rtdb_session::node_runtime::NodeOptions;
    use rtdb_session::{feeds::{AdapterReadDelivery, AdapterReadGrant}};
    use rtdb_cell::PlacementAt;
    use rtdb_session::serving::Attachment;
    use rtdb_store::PutOutcome;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_cell::records::{Resume, ScopeRef, Suspension, SuspensionRecord};
    use rtdb_store::{register::{Cell, Db}, directory::registers::terminal::TerminalCut};
    use rtdb_cell::registers::{Registers};
    use rtdb_testkit::placed::TestCell;
    use rtdb_value::timestamp::Timestamp;
    use rtdb_writer::{Narrowing, SeatGrant};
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

    /// A typed change route whose page is captured at its snapshot, then held until the test releases its delivery.
    #[derive(Debug, Default)]
    struct DelayedChanges {
        ready: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl AdapterChangesRoute<Database> for DelayedChanges {
        async fn changes(&self, call: &AdapterReadCall<Database>, request: &proto::ChangesRequest, _: Wait) -> Outcome<ChangePoll> {
            let page = proto::RowChangePage {
                after: request.after,
                through: Some(proto::Cut { database_id: call.database_id().to_wire(), position: request.after, time_micros: None }),
                ..Default::default()
            };
            self.ready.notify_one();
            self.release.notified().await;
            Ok(Poll::Ready(RowChangeResponse::Page(page)))
        }

        async fn wait_for_changes(&self, _: &AdapterReadCall<Database>, _: &proto::ChangesRequest, _: u64) -> Outcome<()> {
            unreachable!()
        }
    }

    async fn start(read: Arc<dyn AdapterRoute<Database>>, cell: &TestCell, registers: &Registers) -> (Running, u64, Arc<Attachment>) {
        start_with(read, Arc::new(NodeChanges), cell, registers).await
    }

    async fn start_with(
        read: Arc<dyn AdapterRoute<Database>>, changes: Arc<dyn AdapterChangesRoute<Database>>, cell: &TestCell, registers: &Registers,
    ) -> (Running, u64, Arc<Attachment>) {
        let running = Running::start_with_options(
            Some("secret"),
            FlightConfig {
                adapter: Some(Arc::new(AdapterServer { read: Some(read), changes: Some(changes), ..Default::default() })),
                ..Default::default()
            },
            &[],
            None,
            NodeOptions::default(),
        ).await;
        cell.create(DATABASE).await;
        let logs = cell.logs().with_storage(
            cell.storage().clone()
                .with_row_deadline_store(registers.shared().objects().clone())
                .with_census_fence_reader(Arc::new(registers.control_records())),
        );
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

    fn table() -> proto::Table {
        proto::Table { schema: "public".into(), name: "rows".into() }
    }

    /// Defines the typed table `public.rows` through the writer's own typed submit.
    async fn define(writer: &Attachment) {
        use rtdb_session::Adapter;
        let cancellation = tokio_util::sync::CancellationToken::new();
        let bound = writer.adapter_writer(&cancellation).await.unwrap();
        let binding = WriterBinding { database: TENANT, db_log: bound.db_log, epoch: WriterEpoch(bound.epoch) };
        let request = proto::SubmitRequest {
            database_id: TENANT.to_wire(),
            retry_key: vec![3; 16].into(),
            mutations: vec![proto::Mutation {
                op: Some(proto::mutation::Op::Define(proto::TableDef { table: Some(table()), ..Default::default() })),
            }],
            ..Default::default()
        };
        let submit = rtdb_cell_api::protocol::lower_data_submit(&binding, &request, request.encoded_len()).unwrap();
        writer.adapter_submit(bound.epoch, [0; 32], submit, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None, &cancellation)
            .await.unwrap();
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

    /// A typed read: one count query over `public.rows`.
    fn typed_read() -> proto::ReadRequest {
        let count = proto::Query {
            predicate: Some(proto::Predicate { table: Some(table()), ..Default::default() }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
        };
        proto::ReadRequest { queries: vec![count], ..read() }
    }

    fn typed_changes() -> proto::ChangesRequest {
        proto::ChangesRequest {
            database_id: TENANT.to_wire(),
            selections: vec![proto::Selection { table: Some(table()), ..Default::default() }],
            ..Default::default()
        }
    }

    fn changes_outcome(reply: Bytes) -> changes_reply::Outcome {
        proto::ChangesReply::decode(reply).unwrap().outcome.unwrap()
    }

    fn read_outcome(reply: Bytes) -> read_reply::Outcome {
        proto::ReadReply::decode(reply).unwrap().outcome.unwrap()
    }

    #[tokio::test]
    async fn writer_epoch_mismatch_refuses_typed_reads_retained_reads_and_typed_changes() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (running, epoch, writer) = start(Arc::new(NodeRead), &cell, &registers).await;
        define(&writer).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let stale = Reason::WriterEpochStale(WriterEpochStale { current_scope: scope(epoch) });
        for request in [
            read(),
            proto::ReadRequest { at: Some(0), require_cut_evidence: true, ..read() },
            typed_read(),
        ] {
            let reply = scoped_exchange(&mut client, epoch + 1, "rtdb.data.v1.read", request).await;
            assert!(matches!(read_outcome(reply), read_reply::Outcome::Refusal(refused) if refused.reason == Some(stale.clone())));
        }

        let reply = scoped_exchange(&mut client, epoch + 1, "rtdb.data.v1.changes", typed_changes()).await;
        assert!(matches!(changes_outcome(reply), changes_reply::Outcome::Refusal(refused) if refused.reason == Some(stale)));
        let matching = scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", typed_read()).await;
        assert!(matches!(read_outcome(matching), read_reply::Outcome::Page(page) if page.answers.len() == 1));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_read_delayed_past_writer_retirement_returns_gone_without_a_page() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedRead::default());
        let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", read()).await
        });
        delay.ready.notified().await;
        let successor = Arc::new(Attachment::new(
            rtdb_cell::database_handle::DatabaseHandle::open(
                cell.writer_with_grant(DATABASE, 2, SeatGrant::Serving { retired_through: epoch }).await,
            ),
            Arc::clone(&cell.memory),
        ));
        let successor_epoch = cell.logs().head(DATABASE).await.unwrap().version.0;
        assert!(successor_epoch > epoch);
        let permit = running.node.try_reserve_placed_open().unwrap().unwrap();
        running.node.attach_multi(
            "tenant-resumed".into(),
            Arc::clone(&successor),
            PlacementAt { database: DATABASE, version: successor_epoch, segment: 2 },
            permit,
        ).await.unwrap();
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
        assert!(matches!(registers.control_records().put_suspension(&Cell::new("cell"), db, None, &resumed).await.unwrap(), PutOutcome::Applied(_)));
        writer.maintenance().restrict(Narrowing::ToErasureOnly).await.unwrap();
        delay.release.notify_one();
        let reply = read_outcome(pending.await.unwrap());
        assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::Suspended(_)))));
        let mut resumed_client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant-resumed")).await;
        let retired_reply = read_outcome(scoped_exchange(&mut resumed_client, epoch, "rtdb.data.v1.read", read()).await);
        let read_reply::Outcome::Refusal(refused) = retired_reply else { panic!("a retired epoch must never serve a page: {retired_reply:?}") };
        assert_eq!(refused.reason, Some(Reason::Gone(Gone { current_scope: scope(successor_epoch), ..Default::default() })));
        drop(successor);
        running.stop().await;
    }

    #[test]
    fn a_successor_fencing_before_the_final_scope_check_refuses_the_captured_read() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let registers = Registers::new(Arc::new(MemoryStore::default()));
            let cell = TestCell::new(Arc::new(|| Timestamp(10)));
            let delay = Arc::new(DelayedRead::default());
            let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
            define(&writer).await;
            let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let pending = tokio::spawn(async move {
                scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", typed_read()).await
            });
            delay.ready.notified().await;
            monotonic.sleep(Duration::from_millis(log.limits.unwrap().quiet_ms)).await;
            let successor = cell.writer_with_grant(DATABASE, 2, SeatGrant::Serving { retired_through: epoch }).await;
            let successor_epoch = log.head().await.unwrap().version.0;
            delay.release.notify_one();
            let reply = read_outcome(pending.await.unwrap());
            let read_reply::Outcome::Refusal(refused) = reply else { panic!("a successor fenced the read's epoch: {reply:?}") };
            assert_eq!(refused.reason, Some(Reason::WriterEpochStale(WriterEpochStale { current_scope: scope(successor_epoch) })));
            drop(successor);
            running.stop().await;
        });
    }

    #[test]
    fn a_read_valid_at_its_final_scope_check_hands_off_after_a_successor_fence() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let registers = Registers::new(Arc::new(MemoryStore::default()));
            let cell = TestCell::new(Arc::new(|| Timestamp(10)));
            let delay = Arc::new(DelayedGrant::default());
            let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
            define(&writer).await;
            let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let pending = tokio::spawn(async move {
                scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", typed_read()).await
            });
            delay.ready.notified().await;
            monotonic.sleep(Duration::from_millis(log.limits.unwrap().quiet_ms)).await;
            let successor = cell.writer(DATABASE, 2).await;
            assert!(log.head().await.unwrap().version.0 > epoch);
            assert!(writer.handle().adapter_scope(epoch, None).await.is_err());
            delay.release.notify_one();
            assert!(matches!(read_outcome(pending.await.unwrap()), read_reply::Outcome::Page(page) if page.answers.len() == 1));
            drop(successor);
            running.stop().await;
        });
    }

    #[tokio::test]
    async fn a_suspend_during_a_scoped_read_refuses_delivery_on_the_same_segment() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedRead::default());
        let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
        define(&writer).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.read", typed_read()).await
        });
        delay.ready.notified().await;
        writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
        let db = Db(DATABASE);
        let suspending = SuspensionRecord::Suspending {
            scope: ScopeRef { database_id: db, writer_epoch: epoch }, retry_key: vec![1; 16], retired_through: 0,
        };
        assert!(matches!(registers.control_records().put_suspension(&Cell::new("cell"), db, None, &suspending).await.unwrap(), PutOutcome::Applied(_)));
        writer.maintenance().restrict(Narrowing::ToErasureOnly).await.unwrap();
        delay.release.notify_one();
        let reply = read_outcome(pending.await.unwrap());
        assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::Suspended(_)))));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_suspend_during_a_scoped_typed_change_poll_delivers_no_page() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedChanges::default());
        let (running, epoch, writer) = start_with(Arc::new(NodeRead), delay.clone(), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.changes", typed_changes()).await
        });
        delay.ready.notified().await;
        writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
        let db = Db(DATABASE);
        let suspending = SuspensionRecord::Suspending {
            scope: ScopeRef { database_id: db, writer_epoch: epoch }, retry_key: vec![1; 16], retired_through: 0,
        };
        assert!(matches!(registers.control_records().put_suspension(&Cell::new("cell"), db, None, &suspending).await.unwrap(), PutOutcome::Applied(_)));
        writer.maintenance().restrict(Narrowing::ToErasureOnly).await.unwrap();
        delay.release.notify_one();
        let reply = changes_outcome(pending.await.unwrap());
        assert!(matches!(reply, changes_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::Suspended(_)))));
        running.stop().await;
    }

    #[test]
    fn a_successor_fencing_after_a_captured_typed_change_page_refuses_it() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let registers = Registers::new(Arc::new(MemoryStore::default()));
            let cell = TestCell::new(Arc::new(|| Timestamp(10)));
            let delay = Arc::new(DelayedChanges::default());
            let (running, epoch, writer) = start_with(Arc::new(NodeRead), delay.clone(), &cell, &registers).await;
            let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let pending = tokio::spawn(async move {
                scoped_exchange(&mut client, epoch, "rtdb.data.v1.changes", typed_changes()).await
            });
            delay.ready.notified().await;
            monotonic.sleep(Duration::from_millis(log.limits.unwrap().quiet_ms)).await;
            let successor = cell.writer_with_grant(DATABASE, 2, SeatGrant::Serving { retired_through: epoch }).await;
            let successor_epoch = log.head().await.unwrap().version.0;
            delay.release.notify_one();
            let reply = changes_outcome(pending.await.unwrap());
            let changes_reply::Outcome::Refusal(refused) = reply else { panic!("a successor fenced the change page's epoch: {reply:?}") };
            assert_eq!(refused.reason, Some(Reason::WriterEpochStale(WriterEpochStale { current_scope: scope(successor_epoch) })));
            drop(successor);
            running.stop().await;
        });
    }

    #[tokio::test]
    async fn a_scoped_typed_change_page_valid_at_its_final_scope_check_is_delivered() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedChanges::default());
        let (running, epoch, _) = start_with(Arc::new(NodeRead), delay.clone(), &cell, &registers).await;
        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let pending = tokio::spawn(async move {
            scoped_exchange(&mut client, epoch, "rtdb.data.v1.changes", typed_changes()).await
        });
        delay.ready.notified().await;
        delay.release.notify_one();
        assert!(matches!(changes_outcome(pending.await.unwrap()), changes_reply::Outcome::Page(_)));
        running.stop().await;
    }
}

mod erase {
    use std::sync::Arc;

    use futures::{TryStreamExt, stream};
    use prost::Message;
    use rtdb_cell_api::protocol::proto::{self, erase_id, erase_reply, erase_request, refusal::Reason};
    use rtdb_data_api::{AdapterServer, NodeErase};
    use rtdb_flight_sql::FlightConfig;
    use rtdb_session::node_runtime::NodeOptions;
    use rtdb_cell::PlacementAt;
    use rtdb_session::serving::Attachment;
    use rtdb_session::cut::{QuerySource, Reads};
    use rtdb_testkit::placed::TestCell;
    use rtdb_tx::transact::{Cell as TxCell, Declaration, Op, Row, Transact, Window};
    use {rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value}, rtdb_fold_persisted::read::ReadSelector};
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
            request_digest: None,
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
    async fn visible(running: &Running, name: &str, at: ReadSelector, ids: &[EntityId]) -> (Vec<EntityId>, u64) {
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
                ReadSelector::exact(written.basis),
                ReadSelector::exact(basis(erase_ints_cut.position)),
                ReadSelector::exact(basis(erase_strs_cut.position)),
                ReadSelector::latest(),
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
        use rtdb_store::register::Db;
        use rtdb_writer::{ScopeRef, SeatGrant, WriterAdmission};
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
        let ids = [1, 2].map(EntityId::Integer);
        let initial = cell.writer(DATABASE, 1).await;
        let written = initial.transact(request(1, vec![put("ints", &ids), erasable("ints")]).into()).await.unwrap();
        let fence = written.basis.position();
        drop(initial);
        let suspended_writer = cell.writer_with_grant(
            DATABASE,
            1,
            SeatGrant::from_admission(WriterAdmission::Suspended {
                scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 },
                fence: Some(TerminalCut { position: fence, time_micros: None }),
                retired_through: 0,
            }),
        ).await;
        let serving = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(suspended_writer), Arc::clone(&cell.memory)));
        let epoch = serving.local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_placed_open().unwrap().unwrap();
        running.node.attach_multi(
            "tenant".into(),
            Arc::clone(&serving),
            PlacementAt { database: DATABASE, version: epoch, segment: 2 },
            permit,
        ).await.unwrap();
        let keys = |id: i64| erase_request::Selector::Keys(proto::EraseKeys {
            keys: vec![], ids: vec![proto::EraseId { id: Some(erase_id::Id::Integer(id)) }],
        });

        let mut client = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
        let mut bound = client.request(stream::iter(adapter_request("rtdb.data.v1.erase", [erase(9, "ints", keys(1))])));
        bound.metadata_mut().insert(rtdb_native_api::flight::wire::WRITER_EPOCH_HEADER, epoch.to_string().parse().unwrap());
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
        let (read, _) = visible(&running, "ints", ReadSelector::latest(), &ids).await;
        assert_eq!(read, vec![ids[1].clone()], "a read that names no writer epoch is served while suspended");
        running.stop().await;
    }
}
