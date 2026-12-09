use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;
use rtdb_adapter_api::{CellClient, DataClient};
use rtdb_cell_api::protocol::{
    DatabaseId, Outcome, SubmitResult, WriterBinding, decode_status_refusal, proto,
};
use rtdb_cell_api::{AdapterLifecycleRoute, CellRoutes};
use rtdb_data_api::{
    AdapterHoldRoute, AdapterRead, AdapterReadCall, AdapterRoute, AdapterSubmitRoute, AdapterWriteCall,
    DataRoutes,
};
use rtdb_flight_sql::{FlightPorts, FlightTransport, ServerHandle};
use rtdb_native_api::admin::v1 as admin;
use rtdb_session::node_runtime::Database;
use {rtdb_value::coord::WriterEpoch, rtdb_budget::kernel::{DatabaseId as KernelDatabaseId}};
use tonic::{Code, Request, Status, transport::Channel};

use super::{Client, Running, support::Grpc};

const TENANT: DatabaseId = DatabaseId([17; 16]);

/// A `rtdb.data.v1.Data` client on a fixture's listener. gRPC keeps no session: every call carries its own
/// `authorization`, and names its database and writer epoch in its typed request.
#[derive(Clone)]
struct Data {
    client: DataClient<Channel>,
    authorization: Option<tonic::metadata::AsciiMetadataValue>,
}

impl Data {
    /// `credentials` is `user:secret`, sent as Basic credentials; `None` sends none.
    async fn connect(server: &ServerHandle, credentials: Option<&str>) -> Self {
        use base64::Engine as _;
        let channel = Channel::from_shared(format!("http://{}", server.address())).unwrap().connect().await.unwrap();
        let authorization = credentials.map(|credentials| {
            format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(credentials)).parse().unwrap()
        });
        Self { client: DataClient::new(channel), authorization }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(authorization) = &self.authorization {
            request.metadata_mut().insert("authorization", authorization.clone());
        }
        request
    }

    async fn read(&mut self, request: proto::ReadRequest) -> Result<Vec<proto::ReadReply>, Status> {
        let request = self.request(request);
        self.client.read(request).await?.into_inner().try_collect().await
    }

    /// The outcome of a read answered in one reply.
    async fn read_outcome(&mut self, request: proto::ReadRequest) -> proto::read_reply::Outcome {
        let replies = self.read(request).await.unwrap();
        let [reply] = replies.as_slice() else { panic!("expected one Read reply: {replies:?}") };
        reply.outcome.clone().unwrap()
    }

    /// One submit session of `requests`, answered in request order.
    async fn submit(&mut self, requests: Vec<proto::SubmitRequest>) -> Result<Vec<proto::SubmitReply>, Status> {
        let request = self.request(stream::iter(requests));
        self.client.submit(request).await?.into_inner().try_collect().await
    }
}

/// A `rtdb.cell.v1.Cell` client on a fixture's listener; every call carries its own `authorization`.
struct Cell {
    client: CellClient<Channel>,
    authorization: Option<tonic::metadata::AsciiMetadataValue>,
}

impl Cell {
    /// `credentials` is `user:secret`, sent as Basic credentials; `None` sends none.
    async fn connect(server: &ServerHandle, credentials: Option<&str>) -> Self {
        use base64::Engine as _;
        let channel = Channel::from_shared(format!("http://{}", server.address())).unwrap().connect().await.unwrap();
        let authorization = credentials.map(|credentials| {
            format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(credentials)).parse().unwrap()
        });
        Self { client: CellClient::new(channel), authorization }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(authorization) = &self.authorization {
            request.metadata_mut().insert("authorization", authorization.clone());
        }
        request
    }
}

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

fn read_request(database: &str) -> proto::ReadRequest {
    proto::ReadRequest {
        database: database.into(),
        database_id: Some(TENANT.to_wire()),
        at: Some(11),
        ..Default::default()
    }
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
    let running = Running::start_with_grpc(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        Grpc {
            data: Some(DataRoutes { read: Arc::new(SurvivingRead), ..DataRoutes::node() }),
            trust_roots: Some(Arc::new(NoRootLookup)),
            ..Grpc::default()
        },
        &["tenant"],
    ).await;
    let mut client = Data::connect(&running.server, None).await;
    let mut request = client.request(read_request("tenant"));
    request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, "not-a-chain".parse().unwrap());
    let err = client.client.read(request).await.unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);
    running.stop().await;
}

/// A Flight SQL handshake on `server` naming `tenant`, carrying `chain` and, when given, `authorization`.
async fn chain_handshake(server: &ServerHandle, chain: &str, authorization: Option<&str>) -> Status {
    let channel = Channel::from_shared(format!("http://{}", server.address())).unwrap().connect().await.unwrap();
    let mut client = arrow_flight::flight_service_client::FlightServiceClient::new(channel);
    let mut request = Request::new(stream::iter([arrow_flight::HandshakeRequest::default()]));
    request.metadata_mut().insert("x-xtdb-database", "tenant".parse().unwrap());
    request.metadata_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, chain.parse().unwrap());
    if let Some(authorization) = authorization {
        request.metadata_mut().insert("authorization", authorization.parse().unwrap());
    }
    client.handshake(request).await.err().expect("the chain is refused")
}

#[tokio::test]
async fn a_flight_sql_capability_chain_is_admitted_against_the_connection_key_before_any_root_lookup() {
    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        Grpc { trust_roots: Some(Arc::new(NoRootLookup)), ..Grpc::default() }, &["tenant"],
    ).await;
    let refused = chain_handshake(&running.server, "not-a-chain", None).await;
    assert_eq!(refused.code(), Code::Unauthenticated, "an unkeyed connection proves no key for the chain");
    running.stop().await;
}

#[tokio::test]
async fn a_flight_sql_capability_chain_is_refused_without_trust_roots_or_beside_a_session() {
    let running = Running::start_with_placements(Some("secret"), FlightTransport::default(), &["tenant"]).await;
    let refused = chain_handshake(&running.server, "not-a-chain", None).await;
    assert_eq!(refused.code(), Code::Unauthenticated);
    assert!(refused.message().contains("trust roots"), "{refused:?}");

    let session = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let bearer = session.headers.get("authorization").unwrap().to_str().unwrap().to_owned();
    let resumed = chain_handshake(&running.server, "not-a-chain", Some(&bearer)).await;
    assert_eq!(resumed.code(), Code::Unauthenticated);
    assert!(resumed.message().contains("its own Flight SQL session"), "{resumed:?}");
    running.stop().await;
}

#[tokio::test]
async fn adapter_read_returns_the_surviving_cut_on_its_authenticated_placement() {
    let running = Running::start_with_data(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        DataRoutes { read: Arc::new(SurvivingRead), ..DataRoutes::node() },
        &["tenant", "other"],
    )
    .await;
    let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
    let proto::read_reply::Outcome::Refusal(refusal) = client.read_outcome(read_request("tenant")).await else {
        panic!("expected a typed Read refusal");
    };
    assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    let Some(proto::refusal::Reason::LogRegressed(regressed)) = refusal.reason else {
        panic!("expected a surviving log cut");
    };
    let head = regressed.head.unwrap();
    assert_eq!(head.database_id.as_ref(), &[17; 16]);
    assert_eq!(head.position, 7);

    let unrouted = client.read(read_request("missing")).await.unwrap_err();
    let decoded = decode_status_refusal(&unrouted).expect("routing failure carries typed Refusal");
    assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Gone(_))), "{decoded:?}");

    client.authorization = Some("Bearer unknown-session".parse().unwrap());
    let bad_session = client.read(read_request("tenant")).await.unwrap_err();
    assert_eq!(bad_session.code(), Code::Unauthenticated);
    let decoded = decode_status_refusal(&bad_session).expect("auth failure carries typed Refusal");
    assert_eq!(decoded.effect(), proto::refusal::Effect::NotApplied);
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::Unauthorized(_))));

    let mut flight = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    flight.headers.remove("cookie");
    flight.headers.insert("authorization", "Bearer unknown-session".parse().unwrap());
    let bad_handshake = flight.request(stream::iter([arrow_flight::HandshakeRequest::default()]));
    let handshake_err = flight.client.handshake(bad_handshake).await.unwrap_err();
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
        use rtdb_cell::database_handle::delivery::AnswerRead;
        use rtdb_unit_store::{HeldView, ReadLease};
        let owner = self.0.lock().unwrap().take().unwrap();
        let held = HeldView::new(owner);
        let monotonic = rtdb_effects::system::monotonic();
        let lease = Arc::new(ReadLease::until(
            monotonic.now().saturating_add(std::time::Duration::from_secs(30)),
            Arc::clone(&monotonic),
        ));
        let delivery = Arc::new(AnswerRead::new(
            rtdb_budget::memory::MemoryBudget::new(1 << 20),
            monotonic,
            rtdb_effects::system::wall(),
        ));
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
    let running = Running::start_with_data(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        DataRoutes { read: Arc::new(HeldRead(std::sync::Mutex::new(Some(owner)))), ..DataRoutes::node() },
        &["tenant"],
    )
    .await;
    let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
    let proto::read_reply::Outcome::Page(page) = client.read_outcome(read_request("tenant")).await else {
        panic!("expected a successful Read page");
    };
    assert!(page.complete);
    assert_eq!(page.cut.unwrap().position, 11);
    let expected = rtdb_format::census::CensusRegister::ungrouped();
    assert_eq!(page.register_version, expected.version());
    assert_eq!(page.register_digest.as_ref(), &expected.digest());
    assert!(lifetime.upgrade().is_some(), "the connection's egress keeps the view after the terminal reply");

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

fn ordered_submit(database: &str, time: i64) -> proto::SubmitRequest {
    proto::SubmitRequest {
        database: database.into(),
        database_id: TENANT.to_wire(),
        retry_key: Bytes::from(vec![time as u8; 16]),
        ..Default::default()
    }
}

#[tokio::test]
async fn adapter_submit_uses_one_authenticated_writer_binding() {
    let submit = Arc::new(OrderedSubmit::default());
    let running = Running::start_with_data(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        DataRoutes { submit: submit.clone(), ..DataRoutes::node() },
        &["tenant"],
    )
    .await;
    let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;

    let unrouted = client.submit(vec![ordered_submit("missing", 50)]).await.unwrap_err();
    assert!(decode_status_refusal(&unrouted).is_some(), "routing failure carries typed Refusal: {unrouted:?}");
    assert_eq!(submit.bindings.load(Ordering::Relaxed), 0, "a session refused before routing binds no writer");

    let replies = client.submit([51, 52].map(|time| ordered_submit("tenant", time)).to_vec()).await.unwrap();
    let [first, second] = replies.as_slice() else {
        panic!("expected two Submit replies: {replies:?}");
    };
    for (reply, requested_time) in [first, second].into_iter().zip([51, 52]) {
        let Some(proto::submit_reply::Outcome::Validated(validated)) = reply.outcome.clone() else {
            panic!("expected a validated Submit reply");
        };
        assert_eq!(validated.cut.unwrap().position, requested_time as u64);
    }
    assert_eq!(submit.bindings.load(Ordering::Relaxed), 1);
    assert_eq!(*submit.submissions.lock().unwrap(), [51, 52]);

    // The first submit binds the session's database: a later submit naming another is refused before the writer.
    let request = client.request(stream::iter([ordered_submit("tenant", 53), ordered_submit("other", 54)]));
    let mut replies = client.client.submit(request).await.unwrap().into_inner();
    assert!(matches!(replies.message().await.unwrap().and_then(|reply| reply.outcome), Some(proto::submit_reply::Outcome::Validated(_))));
    let rebound = replies.message().await.unwrap_err();
    let decoded = decode_status_refusal(&rebound).expect("a session naming another database carries typed Refusal");
    assert!(matches!(decoded.reason, Some(proto::refusal::Reason::InvalidRequest(_))), "{decoded:?}");
    assert_eq!(*submit.submissions.lock().unwrap(), [51, 52, 53]);
    running.stop().await;
}

struct PoolRoute {
    writer: rtdb_flight_sql::ServerHandle,
    readers: Arc<crate::fixtures::placed_cell::PlacedCell>,
}

impl std::fmt::Debug for PoolRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolRoute").field("writer", &self.writer.address()).finish_non_exhaustive()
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

    async fn writer(&self, _: &str, _: &rtdb_auth::Principal, origin: rtdb_session::admission::origin::RequestOrigin, _: rtdb_data_api::WriterPurpose) -> rtdb_value::error::Result<rtdb_data_api::WriterTarget> {
        let (ingress, target) = tokio::io::duplex(16 << 10);
        self.writer.accept_pool_relay(Box::new(target), origin.proof, origin.remote)?;
        Ok(rtdb_data_api::WriterTarget::Peer(Box::new(ingress)))
    }
}

#[tokio::test]
async fn pool_data_calls_route_many_databases_locally_and_relay_the_write() {
    let submit = Arc::new(OrderedSubmit::default());
    let writer = Running::start_with_data(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        DataRoutes { submit: submit.clone(), ..DataRoutes::node() }, &["tenant"],
    ).await;
    let reader_ids = 1..=3;
    for id in reader_ids.clone() {
        writer.cell.create(uuid::Uuid::from_bytes([id; 16])).await;
    }
    let receiver = Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes {
        ingress: Some(Arc::new(PoolRoute { writer: writer.server.clone(), readers: Arc::clone(&writer.cell) })),
        ..DataRoutes::node()
    }, &[]).await;
    let client = Data::connect(&receiver.server, Some("xtdb:secret")).await;
    let reads = reader_ids.map(|id| {
        let mut client = client.clone();
        let request = proto::ReadRequest {
            database: format!("db-{id}"), database_id: Some(Bytes::from(vec![id; 16])), require_cut_evidence: true,
            ..Default::default()
        };
        async move {
            let replies = client.read(request).await.unwrap();
            let [reply] = replies.as_slice() else { panic!("expected one Read reply: {replies:?}") };
            assert_eq!(reply.database_id.as_ref(), &[id; 16]);
            let Some(proto::read_reply::Outcome::Page(page)) = reply.outcome.clone() else { panic!("expected local read") };
            let cut = page.cut.unwrap();
            assert_eq!(cut.database_id.as_ref(), &[id; 16]);
            assert_eq!(cut.position, 0);
            assert!(page.complete);
            assert!(matches!(page.evidence.unwrap().anchor, Some(proto::read_cut_evidence::Anchor::Genesis(_))));
        }
    });
    futures::future::join_all(reads).await;
    let write = proto::SubmitRequest { seal_evidence: proto::SealKind::Exact as i32, ..ordered_submit("tenant", 51) };
    let replies = client.clone().submit(vec![write]).await.unwrap();
    let [reply] = replies.as_slice() else { panic!("expected one Submit reply: {replies:?}") };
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

async fn hold(client: &mut Data, request: proto::HoldRequest) -> proto::hold_reply::Outcome {
    let request = client.request(request);
    client.client.hold(request).await.unwrap().into_inner().outcome.unwrap()
}

#[tokio::test]
async fn adapter_hold_is_served_by_its_registered_route_and_one_for_another_database_is_gone() {
    let running = Running::start_with_data(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        DataRoutes { hold: Arc::new(RecordedHold), ..DataRoutes::node() },
        &["tenant"],
    )
    .await;
    let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
    let request = |database: DatabaseId| proto::HoldRequest {
        database: "tenant".into(), database_id: database.to_wire(), hold_id: 3, after: 4, until_micros: Some(99),
    };
    let proto::hold_reply::Outcome::Recorded(cut) = hold(&mut client, request(TENANT)).await else { panic!("expected a recorded hold") };
    assert_eq!(cut.position, 5);
    let proto::hold_reply::Outcome::Refusal(refusal) = hold(&mut client, request(DatabaseId([18; 16]))).await else { panic!("expected a refusal") };
    assert!(matches!(refusal.reason, Some(proto::refusal::Reason::Gone(_))));
    running.stop().await;
}

async fn unhold(client: &mut Data, database: DatabaseId, hold_id: u64) -> proto::unhold_reply::Outcome {
    let request = client.request(proto::UnholdRequest { database: "tenant".into(), database_id: database.to_wire(), hold_id });
    let reply = client.client.unhold(request).await.unwrap().into_inner();
    assert_eq!(reply.database_id, database.to_wire());
    reply.outcome.unwrap()
}

#[tokio::test]
async fn adapter_unhold_releases_only_the_callers_pin_and_a_second_release_succeeds() {
    use proto::unhold_reply::Outcome::{Refusal, Released};

    let running = Running::start_with_data(None, FlightTransport::default(), FlightPorts::default(), DataRoutes::node(), &["tenant"]).await;
    let mut sql = Client::connect_with_database(&running.server, Some("xtdb:"), Some("tenant")).await;
    let mut owner = Data::connect(&running.server, Some("xtdb:")).await;
    let mut other = Data::connect(&running.server, Some("other:")).await;
    let serving = running.serving("tenant");
    let maintenance = serving.maintenance();
    let database = DatabaseId(running.database_id("tenant"));
    sql.update("INSERT INTO docs (_id) VALUES (1)", None).await;
    let first = maintenance.applied_head().await.unwrap().cut();
    let request = proto::HoldRequest {
        database: "tenant".into(), database_id: database.to_wire(), hold_id: 3, after: first.basis.position(),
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
async fn deployments_are_administered_through_the_admin_grpc_service_and_not_on_flight_sql() {
    use rtdb_adapter_api::AdminClient;
    use rtdb_cell_api::AdminRoutes;

    let route = Arc::new(RecordedLifecycle::default());
    let admin_routes = AdminRoutes { lifecycle: Some(route.clone()), authority: Some(Arc::new(Administrators)) };
    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        Grpc { admin: Some(admin_routes), ..Grpc::default() }, &["tenant"],
    ).await;
    let cell = Cell::connect(&running.server, Some("xtdb:secret")).await;
    let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap().connect().await.unwrap();
    let mut client = AdminClient::new(channel);

    let create = admin::CreateDeploymentRequest { deployment: "ledger".into(), database_id: Some(TENANT.to_wire().to_vec()) };
    let created = client.create_deployment(cell.request(create.clone())).await.unwrap().into_inner();
    assert_eq!(created, admin::Deployment {
        deployment: "ledger".into(), basis: None, database_id: TENANT.to_wire().to_vec(), scope: Some(admin_scope()),
    });
    let deleted = client.delete_deployment(cell.request(admin::DeleteDeploymentRequest { deployment: "ledger".into() }))
        .await.unwrap().into_inner();
    assert_eq!(deleted.unreadable_by_micros, DROPPED_DEADLINE);
    assert_eq!(*route.deployments.lock().unwrap(), ["create ledger", "delete ledger"]);

    let nil = admin::CreateDeploymentRequest { database_id: Some(vec![0; 16]), ..create.clone() };
    assert_eq!(client.create_deployment(cell.request(nil)).await.unwrap_err().code(), Code::InvalidArgument);
    let anonymous = Cell::connect(&running.server, None).await;
    assert_eq!(client.create_deployment(anonymous.request(create.clone())).await.unwrap_err().code(), Code::Unauthenticated);
    assert_eq!(route.deployments.lock().unwrap().len(), 2);

    let mut flight = Client::connect_with_database(&running.server, Some("xtdb:secret"), Some("tenant")).await;
    let refused = flight.action("rtdb.admin.v1.CreateDeployment", create.encode_to_vec().into()).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    assert_eq!(route.deployments.lock().unwrap().len(), 2);
    running.stop().await;
}

#[tokio::test]
async fn deployment_administration_without_a_grant_is_unimplemented() {
    use rtdb_adapter_api::AdminClient;
    use rtdb_cell_api::AdminRoutes;

    let route = Arc::new(RecordedLifecycle::default());
    let running = Running::start_with_grpc(
        Some("secret"), FlightTransport::default(), FlightPorts::default(),
        Grpc { admin: Some(AdminRoutes { lifecycle: Some(route.clone()), authority: None }), ..Grpc::default() }, &["tenant"],
    ).await;
    let cell = Cell::connect(&running.server, Some("xtdb:secret")).await;
    let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap().connect().await.unwrap();
    let mut client = AdminClient::new(channel);
    let create = admin::CreateDeploymentRequest { deployment: "ledger".into(), database_id: None };
    assert_eq!(client.create_deployment(cell.request(create)).await.unwrap_err().code(), Code::Unimplemented);
    assert!(route.deployments.lock().unwrap().is_empty());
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
    let running = Running::start_with_grpc(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        Grpc { cell: Some(CellRoutes { lifecycle: Some(route.clone()), heads: None }), ..Grpc::default() },
        &["tenant"],
    )
    .await;
    let mut client = Cell::connect(&running.server, Some("xtdb:secret")).await;
    let create = proto::CreateRequest { name: "ledger".into(), retry_key: vec![7; 16].into(), database_id: TENANT.to_wire(), ..Default::default() };
    let request = client.request(create.clone());
    let outcome = client.client.create(request).await.unwrap().into_inner().outcome.unwrap();
    assert_eq!(outcome, proto::create_reply::Outcome::Created(proto::Created { database_id: TENANT.to_wire(), scope: Some(created_scope()), birth: Some(created_birth()) }));
    assert_eq!(*route.creates.lock().unwrap(), [("xtdb".to_owned(), "ledger".to_owned())]);

    let mut anonymous = Cell::connect(&running.server, None).await;
    let refused = anonymous.client.create(anonymous.request(create)).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated, "the lifecycle requires a named principal");
    assert_eq!(route.creates.lock().unwrap().len(), 1);
    running.stop().await;
}

#[tokio::test]
async fn a_cell_directory_read_is_unimplemented_where_no_directory_route_is_served() {
    let running = Running::start_with_grpc(
        Some("secret"),
        FlightTransport::default(),
        FlightPorts::default(),
        Grpc { cell: Some(CellRoutes::default()), ..Grpc::default() },
        &["tenant"],
    )
    .await;
    let mut client = Cell::connect(&running.server, Some("xtdb:secret")).await;
    let request = client.request(proto::GrantRootsRequest { pool: "p".into() });
    let refused = client.client.grant_roots(request).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
    assert!(decode_status_refusal(&refused).is_some(), "the refusal is typed");
    running.stop().await;
}

mod writer_scope {
    use super::*;
    use std::time::Duration;
    use proto::{changes_reply, read_reply, refusal::{Gone, Reason, WriterEpochStale}};
    use rtdb_cell_api::protocol::{ChangePoll, RowChangeResponse};
    use rtdb_data_api::{AdapterChangesRoute, NodeChanges, NodeRead};
    use rtdb_session::feeds::retained_changes::feed::{Poll, Wait};
    use rtdb_session::{feeds::{AdapterReadDelivery, AdapterReadGrant}};
    use rtdb_cell::PlacementAt;
    use rtdb_session::serving::Attachment;
    use rtdb_cell::registers::{Registers};
    use crate::fixtures::placed_cell::PlacedCell;
    use rtdb_value::timestamp::Timestamp;
    use crate::fixtures::suspension;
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

    async fn start(read: Arc<dyn AdapterRoute<Database>>, cell: &PlacedCell, registers: &Registers) -> (Running, u64, Arc<Attachment>) {
        start_with(read, Arc::new(NodeChanges), cell, registers).await
    }

    async fn start_with(
        read: Arc<dyn AdapterRoute<Database>>, changes: Arc<dyn AdapterChangesRoute<Database>>, cell: &PlacedCell, registers: &Registers,
    ) -> (Running, u64, Arc<Attachment>) {
        let running = Running::start_with_data(
            Some("secret"),
            FlightTransport::default(),
            FlightPorts::default(),
            DataRoutes { read, changes, ..DataRoutes::node() },
            &[],
        ).await;
        cell.create(DATABASE).await;
        let logs = cell.logs().with_storage(
            cell.storage().reattached(|ports| {
                ports.row_deadline_store = Some(registers.shared().objects().clone());
                ports.census_fence_reader = Some(Arc::new(registers.control_records()));
            }),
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

    /// A read of `database` bound to the writer epoch `epoch`, answered in one reply.
    async fn scoped_read(client: &mut Data, database: &str, epoch: u64, request: proto::ReadRequest) -> read_reply::Outcome {
        client.read_outcome(proto::ReadRequest { database: database.into(), writer_epoch: Some(epoch), ..request }).await
    }

    /// A typed change poll of `tenant` bound to the writer epoch `epoch`.
    async fn scoped_changes(client: &mut Data, epoch: u64, request: proto::ChangesRequest) -> changes_reply::Outcome {
        let request = client.request(proto::ChangesRequest { database: "tenant".into(), writer_epoch: Some(epoch), ..request });
        client.client.changes(request).await.unwrap().into_inner().outcome.unwrap()
    }

    fn read() -> proto::ReadRequest {
        proto::ReadRequest { database_id: Some(TENANT.to_wire()), ..Default::default() }
    }

    /// A typed read: one count query over `public.rows`.
    fn typed_read() -> proto::ReadRequest {
        let count = proto::Query {
            predicate: Some(proto::Predicate { table: Some(table()), places: vec![Bytes::from_static(b"public")], ..Default::default() }),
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

    #[tokio::test]
    async fn writer_epoch_mismatch_refuses_typed_reads_retained_reads_and_typed_changes() {
        let registers = crate::fixtures::cell::registers();
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let (running, epoch, writer) = start(Arc::new(NodeRead), &cell, &registers).await;
        define(&writer).await;
        let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
        let stale = Reason::WriterEpochStale(WriterEpochStale { current_scope: scope(epoch) });
        for request in [
            read(),
            proto::ReadRequest { at: Some(0), require_cut_evidence: true, ..read() },
            typed_read(),
        ] {
            let reply = scoped_read(&mut client, "tenant", epoch + 1, request).await;
            assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if refused.reason == Some(stale.clone())));
        }

        let reply = scoped_changes(&mut client, epoch + 1, typed_changes()).await;
        assert!(matches!(reply, changes_reply::Outcome::Refusal(refused) if refused.reason == Some(stale)));
        let matching = scoped_read(&mut client, "tenant", epoch, typed_read()).await;
        assert!(matches!(matching, read_reply::Outcome::Page(page) if page.answers.len() == 1));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_read_delayed_past_writer_retirement_returns_gone_without_a_page() {
        let registers = crate::fixtures::cell::registers();
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedRead::default());
        let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
        let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
        let pending = tokio::spawn(async move {
            scoped_read(&mut client, "tenant", epoch, read()).await
        });
        delay.ready.notified().await;
        let successor = Arc::new(Attachment::new(
            rtdb_cell::database_handle::DatabaseHandle::open(
                suspension::successor(&cell, DATABASE, 2, epoch).await,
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
        suspension::resume(&registers, writer.maintenance(), DATABASE, epoch, successor_epoch).await;
        delay.release.notify_one();
        let reply = pending.await.unwrap();
        assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::Suspended(_)))));
        let mut resumed_client = Data::connect(&running.server, Some("xtdb:secret")).await;
        let retired_reply = scoped_read(&mut resumed_client, "tenant-resumed", epoch, read()).await;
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
            let registers = crate::fixtures::cell::registers();
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let delay = Arc::new(DelayedRead::default());
            let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
            define(&writer).await;
            let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let pending = tokio::spawn(async move {
                scoped_read(&mut client, "tenant", epoch, typed_read()).await
            });
            delay.ready.notified().await;
            monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
            let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
            let successor_epoch = log.head().await.unwrap().version.0;
            delay.release.notify_one();
            let reply = pending.await.unwrap();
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
            let registers = crate::fixtures::cell::registers();
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let delay = Arc::new(DelayedGrant::default());
            let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
            define(&writer).await;
            let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let pending = tokio::spawn(async move {
                scoped_read(&mut client, "tenant", epoch, typed_read()).await
            });
            delay.ready.notified().await;
            monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
            let successor = cell.writer(DATABASE, 2).await;
            assert!(log.head().await.unwrap().version.0 > epoch);
            assert!(writer.handle().adapter_scope(epoch, None).await.is_err());
            delay.release.notify_one();
            assert!(matches!(pending.await.unwrap(), read_reply::Outcome::Page(page) if page.answers.len() == 1));
            drop(successor);
            running.stop().await;
        });
    }

    #[tokio::test]
    async fn a_suspend_during_a_scoped_read_refuses_delivery_on_the_same_segment() {
        let registers = crate::fixtures::cell::registers();
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedRead::default());
        let (running, epoch, writer) = start(delay.clone(), &cell, &registers).await;
        define(&writer).await;
        let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
        let pending = tokio::spawn(async move {
            scoped_read(&mut client, "tenant", epoch, typed_read()).await
        });
        delay.ready.notified().await;
        writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
        suspension::suspend(&registers, writer.maintenance(), DATABASE, epoch).await;
        delay.release.notify_one();
        let reply = pending.await.unwrap();
        assert!(matches!(reply, read_reply::Outcome::Refusal(refused) if matches!(refused.reason, Some(Reason::Suspended(_)))));
        running.stop().await;
    }

    #[tokio::test]
    async fn a_suspend_during_a_scoped_typed_change_poll_delivers_no_page() {
        let registers = crate::fixtures::cell::registers();
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedChanges::default());
        let (running, epoch, writer) = start_with(Arc::new(NodeRead), delay.clone(), &cell, &registers).await;
        let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
        let pending = tokio::spawn(async move {
            scoped_changes(&mut client, epoch, typed_changes()).await
        });
        delay.ready.notified().await;
        writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
        suspension::suspend(&registers, writer.maintenance(), DATABASE, epoch).await;
        delay.release.notify_one();
        let reply = pending.await.unwrap();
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
            let registers = crate::fixtures::cell::registers();
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let delay = Arc::new(DelayedChanges::default());
            let (running, epoch, writer) = start_with(Arc::new(NodeRead), delay.clone(), &cell, &registers).await;
            let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let pending = tokio::spawn(async move {
                scoped_changes(&mut client, epoch, typed_changes()).await
            });
            delay.ready.notified().await;
            monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
            let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
            let successor_epoch = log.head().await.unwrap().version.0;
            delay.release.notify_one();
            let reply = pending.await.unwrap();
            let changes_reply::Outcome::Refusal(refused) = reply else { panic!("a successor fenced the change page's epoch: {reply:?}") };
            assert_eq!(refused.reason, Some(Reason::WriterEpochStale(WriterEpochStale { current_scope: scope(successor_epoch) })));
            drop(successor);
            running.stop().await;
        });
    }

    #[tokio::test]
    async fn a_scoped_typed_change_page_valid_at_its_final_scope_check_is_delivered() {
        let registers = crate::fixtures::cell::registers();
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let delay = Arc::new(DelayedChanges::default());
        let (running, epoch, _) = start_with(Arc::new(NodeRead), delay.clone(), &cell, &registers).await;
        let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
        let pending = tokio::spawn(async move {
            scoped_changes(&mut client, epoch, typed_changes()).await
        });
        delay.ready.notified().await;
        delay.release.notify_one();
        assert!(matches!(pending.await.unwrap(), changes_reply::Outcome::Page(_)));
        running.stop().await;
    }
}

mod erase {
    use std::sync::Arc;

    use bytes::Bytes;
    use prost::Message;
    use rtdb_cell_api::protocol::proto::{self, erase_status_reply, read_reply, refusal::Reason, submit_reply};
    use rtdb_cell_api::protocol::typed_rows;
    use rtdb_data_api::DataRoutes;
    use rtdb_flight_sql::{FlightPorts, FlightTransport};
    use rtdb_cell::PlacementAt;
    use rtdb_session::serving::Attachment;
    use crate::fixtures::placed_cell::PlacedCell;
    use rtdb_tx::typed::model::{ColumnDef, ColumnType, Row, TableDef, TableName, ValidTime, Value};
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::super::Running;
    use super::Data;

    const DATABASE: Uuid = Uuid::from_u128(0x5254_4442_4552_4153);
    const PLACE: &[u8] = b"tenant";

    fn definition() -> TableDef {
        TableDef {
            table: TableName { schema: "public".into(), name: "notes".into() },
            columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: Vec::new(),
            valid_time: false,
            expires: false,
        }
    }

    fn table() -> proto::Table {
        proto::Table { schema: "public".into(), name: "notes".into() }
    }

    fn row(id: &[u8], unit: &[u8]) -> Row {
        Row {
            id: id.to_vec(),
            place: PLACE.to_vec(),
            units: [unit.to_vec()].into(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: [("text".to_owned(), Value::Utf8("held".into()))].into(),
        }
    }

    fn submit(retry: u8, mutations: Vec<proto::mutation::Op>, rows: Vec<proto::TableRows>) -> proto::SubmitRequest {
        proto::SubmitRequest {
            database_id: DATABASE.as_bytes().to_vec().into(),
            retry_key: vec![retry; 16].into(),
            mutations: mutations.into_iter().map(|op| proto::Mutation { op: Some(op) }).collect(),
            rows,
            ..Default::default()
        }
    }

    /// Defines `public.notes` and puts `rows` at one place.
    fn define_and_put(retry: u8, rows: &[Row]) -> proto::SubmitRequest {
        let definition = definition();
        let mut mutations = vec![proto::mutation::Op::Define(rtdb_cell_api::protocol::typed_wire::definition_to_wire(&definition))];
        mutations.extend((0..rows.len()).map(|index| proto::mutation::Op::Put(proto::Put {
            table: Some(table()), row: u32::try_from(index).unwrap(), terms: vec![],
        })));
        let encoded = typed_rows::encode(&definition, rows, None).unwrap();
        submit(retry, mutations, vec![proto::TableRows { table: Some(table()), arrow_ipc: encoded }])
    }

    fn erase(retry: u8, units: &[&[u8]]) -> proto::SubmitRequest {
        submit(retry, vec![proto::mutation::Op::Erase(proto::EraseUnits {
            units: units.iter().map(|unit| Bytes::copy_from_slice(unit)).collect(),
            permit_digest: vec![7; 32].into(),
            hold: None,
        })], vec![])
    }

    /// One submit session of `request` on `tenant`, bound to the writer epoch `epoch` when given.
    async fn submit_at(client: &mut Data, request: proto::SubmitRequest, epoch: Option<u64>) -> submit_reply::Outcome {
        let request = proto::SubmitRequest { database: "tenant".into(), writer_epoch: epoch, ..request };
        let replies = client.submit(vec![request]).await.unwrap();
        let [reply] = replies.as_slice() else { panic!("expected one Submit reply: {replies:?}") };
        reply.outcome.clone().unwrap()
    }

    async fn send(client: &mut Data, request: proto::SubmitRequest) -> submit_reply::Outcome {
        submit_at(client, request, None).await
    }

    async fn status(client: &mut Data, erasure: &Bytes) -> erase_status_reply::Outcome {
        let request = client.request(proto::EraseStatusRequest {
            database: "tenant".into(), database_id: DATABASE.as_bytes().to_vec().into(), erasure: erasure.clone(), writer_epoch: None,
        });
        client.client.erase_status(request).await.unwrap().into_inner().outcome.unwrap()
    }

    /// How many rows of `public.notes` read at `at`, the head when `None`.
    async fn count(client: &mut Data, at: Option<u64>) -> u64 {
        let query = proto::Query {
            predicate: Some(proto::Predicate { table: Some(table()), places: vec![Bytes::from_static(PLACE)], ..Default::default() }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
        };
        let request = proto::ReadRequest {
            database: "tenant".into(), database_id: Some(DATABASE.as_bytes().to_vec().into()), at, queries: vec![query],
            ..Default::default()
        };
        let reply = client.read_outcome(request).await;
        let read_reply::Outcome::Page(page) = reply else { panic!("expected a read page: {reply:?}") };
        match page.answers.as_slice() {
            [proto::Answer { answer: Some(proto::answer::Answer::Count(count)) }] => *count,
            other => panic!("expected one count answer: {other:?}"),
        }
    }

    async fn start() -> Running {
        Running::start_with_data(Some("secret"), FlightTransport::default(), FlightPorts::default(), DataRoutes::node(), &[]).await
    }

    #[tokio::test]
    async fn a_typed_erase_by_unit_over_grpc_masks_exactly_the_unit_rows_at_every_cut_and_reports_its_purge() {
        let running = start().await;
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let serving = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(cell.writer(DATABASE, 1).await), Arc::clone(&cell.memory)));
        let permit = running.node.try_reserve_placed_open().unwrap().unwrap();
        running.node.attach_multi(
            "tenant".into(),
            Arc::clone(&serving),
            PlacementAt { database: DATABASE, version: 1, segment: 1 },
            permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
        let written = match send(&mut client, define_and_put(1, &[row(b"a", b"erased"), row(b"b", b"erased"), row(b"c", b"kept")])).await {
            submit_reply::Outcome::Applied(applied) => applied.cut.unwrap().position,
            other => panic!("the definition and puts apply: {other:?}"),
        };
        assert_eq!(count(&mut client, None).await, 3);

        let (erased_at, erasure) = match send(&mut client, erase(2, &[b"erased"])).await {
            submit_reply::Outcome::Applied(applied) => {
                let [erasure] = applied.erasures.as_slice() else { panic!("one erasure id per erase: {applied:?}") };
                (applied.cut.unwrap().position, erasure.clone())
            }
            other => panic!("an erase by unit applies: {other:?}"),
        };
        assert!(erased_at > written);

        for at in [Some(written), Some(erased_at), None] {
            assert_eq!(count(&mut client, at).await, 1, "only the kept unit's row reads at {at:?}");
        }
        let recorded = crate::fixtures::suspension::erase_ledger_entry(&cell, "test", DATABASE, erased_at).await;
        match status(&mut client, &erasure).await {
            erase_status_reply::Outcome::Pending(pending) => {
                assert_eq!(pending.erased.map(|cut| (cut.position, cut.time_micros)), Some((erased_at, Some(recorded.t_e.0))));
                assert_eq!(pending.erase_by_micros, recorded.erase_by.0, "the pending deadline is the one the ledger entry recorded");
            }
            other => panic!("an erase is pending until its erase job covers it: {other:?}"),
        }
        let no_erase = Bytes::copy_from_slice(&rtdb_tx::adapter_request::erasure_id(rtdb_value::coord::Version(written), 0));
        match status(&mut client, &no_erase).await {
            erase_status_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::NoDecision(_)), .. }) => {}
            other => panic!("a batch whose ledger records no erase has no erase status: {other:?}"),
        }

        serving.maintenance().retained_root(None).await.unwrap();
        let outcomes = cell.collector().run_erasures(DATABASE).await.unwrap();
        assert_eq!(outcomes.len(), 1, "{outcomes:?}");
        for outcome in outcomes.values() {
            assert!(outcome.audit == Some(Default::default()), "{outcome:?}");
        }
        match status(&mut client, &erasure).await {
            erase_status_reply::Outcome::Purged(receipt) => {
                assert_eq!(receipt.erasure, erasure);
                assert_eq!(receipt.erased.map(|cut| cut.position), Some(erased_at));
                assert_eq!(receipt.deadline_micros, recorded.erase_by.0, "the receipt states the deadline the ledger entry recorded");
            }
            other => panic!("the erase job covered the erase: {other:?}"),
        }
        for at in [Some(written), None] {
            assert_eq!(count(&mut client, at).await, 1, "the purge keeps the kept unit's row at {at:?}");
        }

        running.stop().await;
    }

    #[tokio::test]
    async fn while_suspended_an_erase_only_typed_submit_is_recorded_and_a_mixed_or_epoch_bound_one_is_refused_whole() {
        use rtdb_session::Adapter;

        let running = start().await;
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(DATABASE).await;
        let fence = {
            let initial = Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(cell.writer(DATABASE, 1).await), Arc::clone(&cell.memory));
            let cancellation = tokio_util::sync::CancellationToken::new();
            let bound = initial.adapter_writer(&cancellation).await.unwrap();
            let binding = rtdb_cell_api::protocol::WriterBinding {
                database: rtdb_cell_api::protocol::DatabaseId(*DATABASE.as_bytes()),
                db_log: bound.db_log,
                epoch: rtdb_value::coord::WriterEpoch(bound.epoch),
            };
            let request = define_and_put(1, &[row(b"a", b"erased"), row(b"b", b"kept")]);
            let lowered = rtdb_cell_api::protocol::lower_data_submit(&binding, &request, request.encoded_len()).unwrap();
            let (receipt, _) = initial.adapter_submit(
                bound.epoch, [0; 32], lowered, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None, &cancellation,
            ).await.unwrap();
            receipt.basis.position()
        };
        let suspended_writer = crate::fixtures::suspension::suspended(&cell, DATABASE, 1, fence).await;
        let serving = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(suspended_writer), Arc::clone(&cell.memory)));
        let epoch = serving.local_writer_epoch().await.unwrap();
        let permit = running.node.try_reserve_placed_open().unwrap().unwrap();
        running.node.attach_multi(
            "tenant".into(),
            Arc::clone(&serving),
            PlacementAt { database: DATABASE, version: epoch, segment: 2 },
            permit,
        ).await.unwrap();

        let mut client = Data::connect(&running.server, Some("xtdb:secret")).await;
        match submit_at(&mut client, erase(9, &[b"erased"]), Some(epoch)).await {
            submit_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::Suspended(suspended)), .. }) => {
                assert_eq!(suspended.scope.and_then(|scope| scope.r#ref).map(|reference| reference.writer_epoch), Some(1));
                assert_eq!(suspended.fence_cut.map(|cut| cut.position), Some(fence));
            }
            other => panic!("an erase the suspended serving epoch sends is its output, and is refused: {other:?}"),
        }
        assert_eq!(count(&mut client, None).await, 2, "the refused erase never reached the writer: both rows still read");

        // An erase beside a write is a write: refused whole while suspended, and nothing of it reaches the writer.
        let mut mixed = erase(10, &[b"erased"]);
        mixed.mutations.push(proto::Mutation { op: Some(proto::mutation::Op::Delete(proto::RowId {
            table: Some(table()), id: b"b".to_vec().into(), place: PLACE.to_vec().into(),
        })) });
        match send(&mut client, mixed).await {
            submit_reply::Outcome::Refusal(proto::Refusal { reason: Some(Reason::Suspended(suspended)), .. }) => {
                assert_eq!(suspended.fence_cut.map(|cut| cut.position), Some(fence));
            }
            other => panic!("an erase beside a delete is a write, refused while suspended: {other:?}"),
        }
        assert_eq!(count(&mut client, None).await, 2, "the refused mixed submit never reached the writer: both rows still read");

        // Erasure stays recordable on a suspended database: an erase-only submit naming no writer epoch is recorded.
        let erased_at = match send(&mut client, erase(11, &[b"erased"])).await {
            submit_reply::Outcome::Applied(applied) => {
                assert_eq!(applied.erasures.len(), 1, "one erasure id per erase: {applied:?}");
                applied.cut.unwrap().position
            }
            other => panic!("an erase-only submit is recorded while suspended: {other:?}"),
        };
        assert!(erased_at > fence, "the erase moves the head past the fence");
        for at in [Some(fence), Some(erased_at), None] {
            assert_eq!(count(&mut client, at).await, 1, "the row written before the suspension reads as erased at {at:?}");
        }

        // A submit with no primary mutation whose alternative erases only is erasure too: the writer classifies it by
        // the one function pool ingress wakes a parked suspended database by, so it is recorded while suspended.
        let present = proto::Guard { guard: Some(proto::guard::Guard::Absent(proto::Predicate {
            table: Some(table()), places: vec![Bytes::from_static(PLACE)], ..Default::default()
        })) };
        let alternative = proto::SubmitRequest {
            mutations: Vec::new(),
            alternative: Some(proto::Alternative {
                condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![present] })),
                on_false: erase(12, &[b"kept"]).mutations,
            }),
            ..erase(12, &[b"kept"])
        };
        let alternative_at = match send(&mut client, alternative).await {
            submit_reply::Outcome::Applied(applied) => {
                assert!(applied.took_alternative, "the kept row is present, so the alternative erases: {applied:?}");
                assert_eq!(applied.erasures.len(), 1, "one erasure id for the alternative's erase: {applied:?}");
                applied.cut.unwrap().position
            }
            other => panic!("an erase-only alternative with no primary mutation is recorded while suspended: {other:?}"),
        };
        assert!(alternative_at > erased_at, "the alternative's erase moves the head");
        assert_eq!(count(&mut client, None).await, 0, "the kept row reads as erased");
        running.stop().await;
    }
}
