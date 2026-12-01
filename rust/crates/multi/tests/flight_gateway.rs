use std::{
    collections::BTreeSet,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use arrow_flight::{Action, HandshakeRequest, flight_service_client::FlightServiceClient};
use async_trait::async_trait;
use base64::Engine as _;
use bytes::Bytes;
use http::{Request as HttpRequest, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message as _;
use rtdb_auth::{
    AuthConfig, Authenticator, HttpRequest as AuthHttpRequest, HttpResponse as AuthHttpResponse,
    HttpTransport, Secret,
};
use rtdb_columnar::MemoryBudget;
use rtdb_crypt::LocalKms;
use rtdb_db::{MultiDatabase, MultiOptions};
use rtdb_directory::{
    DeploymentRecord, Directory, Lifecycle, MemberId, MemberPool, MemberRecord, MemberRole,
    MemberState, MemoryDirectory, ReplaceOutcome,
};
use rtdb_flight_sql::{
    FlightConfig, LINKED_STORE_RELEASE, REQUEST_STORE_DRAIN_HEADER, RETAINED_STORE_WATCH_HEADER,
    STORE_RELEASE_HEADER, ServerDriver, ServerHandle, StoreReplyPollGate,
    rtdb::{store::v1 as store_proto, v1 as v1_proto},
};
use rtdb_maintenance::CollectionObserver;
use rtdb_multi::{
    capability::CellSecret,
    control::{self, ControlKey, Handler as ControlHandler, Request as ControlRequest, Response as ControlResponse},
    flight_gateway,
    gateway::GatewayOptions,
};
use rtdb_node::{
    ApplicationPlacement, Clock, Membership, MultiServing, Node, NodeOptions, NodeServices,
};
use rtdb_plan::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_storage::MemoryStore;
use rtdb_stream_journal::{
    Epoch, Genesis, Identity, Journal, reference::MemoryJournal,
};
use rtdb_types::{Anomaly, Result as RtdbResult, TableRef, Timestamp};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Status, transport::Channel};
use uuid::Uuid;

const DATABASE: &str = "shop";
const PASSWORD: &str = "cell-test";
const DRAIN_TICKET_HEADER: &str = "x-rtdb-store-drain-ticket";
const LEASE_MICROS: i64 = 1_000_000;
const DRIFT_MICROS: i64 = 1;

#[derive(Clone, PartialEq, prost::Message)]
struct CloseResult {
    #[prost(int32, tag = "1")]
    status: i32,
    #[prost(bool, tag = "2")]
    store_reads_drained: bool,
    #[prost(bytes, tag = "3")]
    store_watch_drain: Vec<u8>,
}

struct NoHttp;
#[async_trait]
impl HttpTransport for NoHttp {
    async fn request(&self, _: AuthHttpRequest) -> RtdbResult<AuthHttpResponse> {
        Err(Anomaly::fault("test/http", "Unexpected HTTP request"))
    }
}

struct Observer;
impl CollectionObserver for Observer {
    fn table_failed(&self, _: Option<&TableRef>, error: &Anomaly) {
        panic!("Unexpected collection failure: {error}");
    }
}

struct Metrics;
impl CatalogMetrics for Metrics {
    fn metrics(&self) -> RtdbResult<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

#[derive(Clone)]
struct SharedClock(Arc<AtomicI64>);

impl SharedClock {
    fn wall_now() -> Self {
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_micros() as i64;
        Self(Arc::new(AtomicI64::new(micros)))
    }

    fn micros(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn advance(&self, delta_micros: i64) {
        self.0.fetch_add(delta_micros, Ordering::SeqCst);
    }
}

impl Clock for SharedClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.micros())
    }
}

struct FlightControl {
    flight_address: String,
}

#[async_trait]
impl ControlHandler for FlightControl {
    async fn handle(&self, request: ControlRequest) -> ControlResponse {
        match request {
            ControlRequest::FlightEndpoint => ControlResponse::FlightEndpoint {
                address: self.flight_address.clone(),
            },
            ControlRequest::Ping => ControlResponse::Done,
            other => ControlResponse::Refused {
                code: "test/unsupported".into(),
                message: format!("unexpected control request: {other:?}"),
            },
        }
    }
}

struct NodeFixture {
    member_id: MemberId,
    node: Node,
    node_task: tokio::task::JoinHandle<RtdbResult<()>>,
    flight: ServerHandle,
    flight_task: tokio::task::JoinHandle<RtdbResult<()>>,
    control_stop: CancellationToken,
    control_task: tokio::task::JoinHandle<RtdbResult<()>>,
    gate: Option<Arc<StoreReplyPollGate>>,
}

impl NodeFixture {
    async fn start(
        member_id: &str,
        secret: Arc<CellSecret>,
        directory: &Arc<dyn Directory>,
        clock: SharedClock,
        with_poll_gate: bool,
    ) -> Self {
        let mut options = NodeOptions::default();
        options.membership = Membership::Placed;
        options.automatic_compaction = false;
        options.automatic_gc = false;
        let memory = MemoryBudget::new(options.execution_memory_bytes);
        let auth = Authenticator::open(
            AuthConfig::SingleRootUser {
                password: Some(Secret::new(PASSWORD)),
            },
            Arc::clone(&memory),
            Arc::new(clock.clone()),
            Arc::new(NoHttp),
        )
        .await
        .unwrap();
        let services = NodeServices {
            clock: Arc::new(clock.clone()),
            ..NodeServices::local(auth.clone(), Arc::new(Observer), auth.clone(), Arc::new(Metrics))
        };
        let (node, driver) = Node::open_with_memory(options, services, Arc::clone(&memory))
            .await
            .unwrap();
        let node_task = tokio::spawn(driver.run());

        let gate = with_poll_gate.then(|| Arc::new(StoreReplyPollGate::default()));
        let mut flight_config = FlightConfig::default();
        flight_config.address = "127.0.0.1:0".parse().unwrap();
        flight_config.forwarded_peer = Some(secret.clone());
        flight_config.store_reply_poll_gate = gate.clone();
        let (flight, flight_driver) =
            ServerDriver::bind_with_clock(flight_config, node.clone(), auth, Arc::new(clock))
                .await
                .unwrap();
        let flight_address = flight.address().to_string();
        let flight_task = tokio::spawn(flight_driver.run());

        let control_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control_address = control_listener.local_addr().unwrap().to_string();
        let control_stop = CancellationToken::new();
        let control_task = tokio::spawn(control::serve(
            control_listener,
            Arc::new(FlightControl {
                flight_address: flight_address.clone(),
            }),
            ControlKey(secret),
            control_stop.clone(),
        ));

        let member = MemberRecord {
            assigned_writer: None,
            id: MemberId(member_id.into()),
            role: MemberRole::Node,
            address: flight_address,
            control_address: Some(control_address),
            availability_zone: "test-az".into(),
            engine_version: "test".into(),
            lease_expires_at_ms: rtdb_directory::now_ms() + 300_000,
            state: MemberState::Eligible,
            drain_target_engine: None,
            pool: MemberPool::General,
            storage_namespaces: None,
            version: 0,
        };
        directory.register_member(member).await.unwrap();

        Self {
            member_id: MemberId(member_id.into()),
            node,
            node_task,
            flight,
            flight_task,
            control_stop,
            control_task,
            gate,
        }
    }

    async fn attach(&self, installation: Uuid, directory_epoch: u64, database: MultiDatabase) {
        let memory = Arc::clone(self.node.memory());
        let serving = Arc::new(MultiServing::new(database, memory));
        let permit = self.node.try_reserve_placed_open().unwrap().unwrap();
        self.node
            .attach_multi(
                DATABASE.into(),
                serving,
                ApplicationPlacement {
                    installation,
                    directory_epoch,
                },
                permit,
            )
            .await
            .unwrap();
    }

    async fn stop(self) {
        self.control_stop.cancel();
        self.control_task.await.unwrap().unwrap();
        self.flight.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.flight_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.node.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.node_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

struct EnrolledSession {
    bearer: String,
    drain_ticket: String,
}

fn reference_genesis(incarnation: Uuid) -> Genesis {
    Genesis::new(Bytes::copy_from_slice(incarnation.as_bytes()))
}

fn open_multi_database(
    installation: Uuid,
    node_ip: IpAddr,
    journal: Arc<dyn Journal>,
    store: Arc<MemoryStore>,
    kms: Arc<LocalKms>,
    clock: SharedClock,
) -> MultiDatabase {
    let genesis = reference_genesis(installation);
    MultiDatabase::new(
        MultiOptions {
            database: installation,
            stream: genesis.stream_id(),
            node: node_ip,
            lease_micros: LEASE_MICROS,
            drift_micros: DRIFT_MICROS,
        },
        journal,
        store,
        kms,
        Arc::new(move || clock.now()),
    )
    .unwrap()
    .with_stream_genesis(genesis)
    .unwrap()
}

async fn channel(address: SocketAddr) -> Channel {
    Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

fn basic_auth() -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("xtdb:{PASSWORD}"))
    )
}

async fn handshake_enrolled(gateway: SocketAddr) -> EnrolledSession {
    let mut flight = FlightServiceClient::new(channel(gateway).await);
    let mut request = Request::new(futures::stream::iter([HandshakeRequest::default()]));
    request.metadata_mut().insert("x-xtdb-database", DATABASE.parse().unwrap());
    request.metadata_mut().insert("authorization", basic_auth().parse().unwrap());
    request
        .metadata_mut()
        .insert(STORE_RELEASE_HEADER, LINKED_STORE_RELEASE.parse().unwrap());
    request
        .metadata_mut()
        .insert(REQUEST_STORE_DRAIN_HEADER, "1".parse().unwrap());
    let response = flight.handshake(request).await.unwrap();
    let bearer = response
        .metadata()
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(bearer.starts_with("Bearer "));
    let drain_ticket = response
        .metadata()
        .get(DRAIN_TICKET_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        response.metadata().get("x-rtdb-store-hold-version").unwrap(),
        "5"
    );
    assert_eq!(
        response.metadata().get("x-rtdb-store-read-hold").unwrap(),
        "1"
    );
    let mut body = response.into_inner();
    assert!(body.message().await.unwrap().is_none());
    EnrolledSession {
        bearer,
        drain_ticket,
    }
}

async fn do_action(
    gateway: SocketAddr,
    bearer: &str,
    action_type: &str,
    payload: Vec<u8>,
    isolated_watch: bool,
) -> Result<Bytes, Status> {
    let mut flight = FlightServiceClient::new(channel(gateway).await);
    let mut request = Request::new(Action {
        r#type: action_type.into(),
        body: payload.into(),
    });
    request.metadata_mut().insert("x-xtdb-database", DATABASE.parse().unwrap());
    request.metadata_mut().insert("authorization", bearer.parse().unwrap());
    if isolated_watch {
        request
            .metadata_mut()
            .insert(RETAINED_STORE_WATCH_HEADER, "1".parse().unwrap());
    }
    let mut stream = flight.do_action(request).await?.into_inner();
    let first = stream
        .message()
        .await?
        .ok_or_else(|| Status::internal("empty action stream"))?;
    assert!(stream.message().await?.is_none());
    Ok(first.body)
}

async fn append_value(
    gateway: SocketAddr,
    bearer: &str,
    incarnation: [u8; 16],
    since: u64,
    request_key: u8,
    key: &[u8],
    value: Vec<u8>,
) -> u64 {
    let body = do_action(
        gateway,
        bearer,
        "rtdb.store.v1.Append",
        store_proto::AppendRequest {
            key: vec![request_key; 16],
            incarnation: incarnation.to_vec(),
            since,
            writes: vec![store_proto::Write {
                key: key.to_vec(),
                value: Some(value),
                key_stamp: None,
                value_stamp: None,
            }],
            ..Default::default()
        }
        .encode_to_vec(),
        false,
    )
    .await
    .unwrap();
    let reply = store_proto::AppendReply::decode(body).unwrap();
    match reply.outcome {
        Some(store_proto::append_reply::Outcome::Committed(stamp)) => stamp.version,
        other => panic!("expected committed append, got {other:?}"),
    }
}

async fn claim_writer(
    gateway: SocketAddr,
    bearer: &str,
    incarnation: [u8; 16],
    epoch: u64,
    assignment: [u8; 16],
    attempt: [u8; 16],
) -> store_proto::WriterFence {
    let body = do_action(
        gateway,
        bearer,
        "rtdb.store.v1.ClaimWriter",
        store_proto::ClaimWriterRequest {
            incarnation: incarnation.to_vec(),
            epoch,
            assignment: assignment.to_vec(),
            attempt: attempt.to_vec(),
            reading_floor_micros: None,
        }
        .encode_to_vec(),
        false,
    )
    .await
    .unwrap();
    let reply = store_proto::ClaimWriterReply::decode(body).unwrap();
    store_proto::WriterFence {
        epoch,
        writer: assignment.to_vec(),
        generation: reply.generation,
        claim: attempt.to_vec(),
    }
}

async fn retain_version(
    gateway: SocketAddr,
    bearer: &str,
    incarnation: [u8; 16],
    at: u64,
    expires_at_micros: i64,
) -> store_proto::HeldVersionKey {
    let body = do_action(
        gateway,
        bearer,
        "rtdb.store.v1.HoldVersion",
        store_proto::HoldVersionRequest {
            incarnation: incarnation.to_vec(),
            operation: Some(store_proto::hold_version_request::Operation::Retain(
                store_proto::RetainVersion {
                    at: Some(at),
                    expires_at_micros: Some(expires_at_micros),
                    change_history: Some(false),
                },
            )),
        }
        .encode_to_vec(),
        false,
    )
    .await
    .unwrap();
    let reply = store_proto::HoldVersionReply::decode(body).unwrap();
    match reply.outcome {
        Some(store_proto::hold_version_reply::Outcome::Held(held)) => held.key.unwrap(),
        other => panic!("expected held version, got {other:?}"),
    }
}

async fn release_version(
    gateway: SocketAddr,
    bearer: &str,
    incarnation: [u8; 16],
    key: store_proto::HeldVersionKey,
) {
    let body = do_action(
        gateway,
        bearer,
        "rtdb.store.v1.HoldVersion",
        store_proto::HoldVersionRequest {
            incarnation: incarnation.to_vec(),
            operation: Some(store_proto::hold_version_request::Operation::Release(key.clone())),
        }
        .encode_to_vec(),
        false,
    )
    .await
    .unwrap();
    let reply = store_proto::HoldVersionReply::decode(body).unwrap();
    assert_eq!(
        reply.outcome,
        Some(store_proto::hold_version_reply::Outcome::Released(key))
    );
}

async fn drain_watch(
    gateway: SocketAddr,
    bearer: &str,
    incarnation: [u8; 16],
    key: store_proto::HeldVersionKey,
    proof: Vec<u8>,
) -> store_proto::DrainedWatchReceiver {
    let body = do_action(
        gateway,
        bearer,
        "rtdb.store.v1.HoldVersion",
        store_proto::HoldVersionRequest {
            incarnation: incarnation.to_vec(),
            operation: Some(store_proto::hold_version_request::Operation::DrainWatch(
                store_proto::DrainWatchReceiver {
                    key: Some(key),
                    proof,
                },
            )),
        }
        .encode_to_vec(),
        false,
    )
    .await
    .unwrap();
    let reply = store_proto::HoldVersionReply::decode(body).unwrap();
    match reply.outcome {
        Some(store_proto::hold_version_reply::Outcome::WatchDrained(drained)) => drained,
        other => panic!("expected drained watch receiver, got {other:?}"),
    }
}

async fn purge_floor(
    gateway: SocketAddr,
    bearer: &str,
    incarnation: [u8; 16],
    since: u64,
    keep_from: u64,
    writer_fence: store_proto::WriterFence,
) -> Result<store_proto::PurgeFloorReply, Status> {
    let body = do_action(
        gateway,
        bearer,
        "rtdb.store.v1.PurgeFloor",
        store_proto::PurgeFloorRequest {
            incarnation: incarnation.to_vec(),
            since: Some(since),
            keep_from: Some(keep_from),
            reads: vec![store_proto::KeyRange {
                start: b"z".to_vec(),
                end: Some(b"{".to_vec()),
            }],
            writer_fence: Some(writer_fence),
            retention_micros: Some(0),
        }
        .encode_to_vec(),
        false,
    )
    .await?;
    Ok(store_proto::PurgeFloorReply::decode(body).unwrap())
}

async fn close_with_drain_ticket(gateway: SocketAddr, drain_ticket: &str) -> CloseResult {
    let mut flight = FlightServiceClient::new(channel(gateway).await);
    let mut request = Request::new(Action {
        r#type: "CloseSession".into(),
        body: Bytes::new(),
    });
    request.metadata_mut().insert("x-xtdb-database", DATABASE.parse().unwrap());
    request
        .metadata_mut()
        .insert(DRAIN_TICKET_HEADER, drain_ticket.parse().unwrap());
    let mut stream = flight.do_action(request).await.unwrap().into_inner();
    let first = stream.message().await.unwrap().unwrap();
    assert!(stream.message().await.unwrap().is_none());
    let closed = CloseResult::decode(first.body).unwrap();
    assert_eq!(closed.status, 1);
    assert!(closed.store_reads_drained);
    assert!(!closed.store_watch_drain.is_empty());
    closed
}

fn error_code(status: &Status) -> Option<String> {
    let bytes = status.metadata().get_bin("rtdb-error-bin")?.to_bytes().ok()?;
    v1_proto::Error::decode(bytes).ok().map(|detail| detail.code)
}

fn read_action_grpc_frame(
    incarnation: [u8; 16],
    at: u64,
    key: store_proto::HeldVersionKey,
) -> Bytes {
    let read = store_proto::ReadRequest {
        ranges: vec![store_proto::KeyRange {
            start: b"a".to_vec(),
            end: Some(b"z".to_vec()),
        }],
        at: Some(at),
        incarnation: incarnation.to_vec(),
        limit: 8,
        retention: Some(key),
        ..Default::default()
    };
    let action = Action {
        r#type: "rtdb.store.v1.Read".into(),
        body: read.encode_to_vec().into(),
    };
    let payload = action.encode_to_vec();
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    Bytes::from(frame)
}

fn decode_single_read_reply(grpc_bytes: &[u8]) -> store_proto::ReadReply {
    assert!(grpc_bytes.len() >= 5);
    assert_eq!(grpc_bytes[0], 0);
    let len = u32::from_be_bytes(grpc_bytes[1..5].try_into().unwrap()) as usize;
    assert_eq!(grpc_bytes.len(), 5 + len);
    let result = arrow_flight::Result::decode(&grpc_bytes[5..]).unwrap();
    store_proto::ReadReply::decode(result.body).unwrap()
}

async fn send_raw_h2_retained_read(
    gateway: SocketAddr,
    bearer: &str,
    frame: Bytes,
    initial_stream_window: u32,
) -> (
    http::Response<hyper::body::Incoming>,
    tokio::task::JoinHandle<()>,
) {
    let tcp = TcpStream::connect(gateway).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    let mut builder = hyper::client::conn::http2::Builder::new(TokioExecutor::new());
    builder
        .initial_stream_window_size(initial_stream_window)
        .initial_connection_window_size(initial_stream_window.max(65_535));
    let (mut sender, connection) = builder.handshake(TokioIo::new(tcp)).await.unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = HttpRequest::builder()
        .method(http::Method::POST)
        .uri("http://localhost/arrow.flight.protocol.FlightService/DoAction")
        .header(header::CONTENT_TYPE, "application/grpc")
        .header(header::TE, "trailers")
        .header("x-xtdb-database", DATABASE)
        .header(header::AUTHORIZATION, bearer)
        .header(RETAINED_STORE_WATCH_HEADER, "1")
        .body(Full::new(frame))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    (response, driver)
}

#[tokio::test]
async fn a_restoring_application_refuses_flight_handshakes() {
    let directory: Arc<dyn Directory> = MemoryDirectory::new();
    let mut record = DeploymentRecord::new("shop", "acme", 0);
    record.lifecycle = Lifecycle::Restoring;
    directory.create_deployment(record).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let options = GatewayOptions::new(Arc::new(CellSecret::new(&[7; 32]).unwrap()));
    let driver = tokio::spawn(flight_gateway::serve(listener, directory, options, cancellation.clone()));
    let mut flight = FlightServiceClient::new(channel(address).await);
    let credentials = base64::engine::general_purpose::STANDARD.encode("xtdb:cell-test");
    for header in [None, Some("x-rtdb-fresh-read"), Some("x-rtdb-exact-read")] {
        let mut request = Request::new(futures::stream::iter([HandshakeRequest::default()]));
        request.metadata_mut().insert("x-xtdb-database", "shop".parse().unwrap());
        request.metadata_mut().insert("authorization", format!("Basic {credentials}").parse().unwrap());
        if let Some(header) = header {
            request.metadata_mut().insert(header, "1".parse().unwrap());
        }
        assert_eq!(flight.handshake(request).await.unwrap_err().code(), Code::Unavailable);
    }
    cancellation.cancel();
    driver.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_store_reply_refuses_delivery_when_attachment_is_invalidated_before_poll() {
    let secret = Arc::new(CellSecret::new(&[11; 32]).unwrap());
    let directory: Arc<dyn Directory> = MemoryDirectory::new();
    let clock = SharedClock::wall_now();
    let journal = MemoryJournal::default();
    let store = Arc::new(MemoryStore::default());
    let kms = Arc::new(LocalKms::new({
        let clock = clock.clone();
        move || clock.micros()
    }));
    let installation = Uuid::from_u128(0x101);
    let incarnation = *installation.as_bytes();

    let writer_ip = IpAddr::from([127, 0, 0, 1]);
    let mut db = open_multi_database(
        installation,
        writer_ip,
        Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
        Arc::clone(&store),
        Arc::clone(&kms),
        clock.clone(),
    );
    db.create().await.unwrap();
    db.tick(&BTreeSet::from([writer_ip])).await.unwrap();

    let node1 = NodeFixture::start("node-1", Arc::clone(&secret), &directory, clock.clone(), true).await;
    node1.attach(installation, 1, db).await;

    let mut deployment = DeploymentRecord::new(DATABASE, "acme", 0);
    deployment.id = installation.to_string();
    deployment.holder = Some(node1.member_id.clone());
    deployment.epoch = 1;
    directory.create_deployment(deployment).await.unwrap();

    let gateway_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway_addr = gateway_listener.local_addr().unwrap();
    let gateway_stop = CancellationToken::new();
    let gateway_task = tokio::spawn(flight_gateway::serve(
        gateway_listener,
        Arc::clone(&directory),
        GatewayOptions::new(Arc::clone(&secret)),
        gateway_stop.clone(),
    ));

    let session = handshake_enrolled(gateway_addr).await;
    let old = append_value(
        gateway_addr,
        &session.bearer,
        incarnation,
        0,
        1,
        b"a",
        b"retained-secret-body".to_vec(),
    )
    .await;
    let _current = append_value(
        gateway_addr,
        &session.bearer,
        incarnation,
        old,
        2,
        b"a",
        b"current-body".to_vec(),
    )
    .await;
    let hold_key = retain_version(
        gateway_addr,
        &session.bearer,
        incarnation,
        old,
        clock.micros() + 60_000_000,
    )
    .await;

    let read_request = store_proto::ReadRequest {
        ranges: vec![store_proto::KeyRange {
            start: b"a".to_vec(),
            end: Some(b"b".to_vec()),
        }],
        at: Some(old),
        incarnation: incarnation.to_vec(),
        limit: 4,
        retention: Some(hold_key.clone()),
        ..Default::default()
    };
    let control = store_proto::ReadReply::decode(
        do_action(
            gateway_addr,
            &session.bearer,
            "rtdb.store.v1.Read",
            read_request.encode_to_vec(),
            true,
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert_eq!(control.at, old);
    assert_eq!(
        control.pages[0].entries[0].value.as_deref(),
        Some(b"retained-secret-body".as_slice())
    );

    let gate = node1.gate.as_ref().unwrap().clone();
    gate.arm_once();
    let pending = tokio::spawn({
        let bearer = session.bearer.clone();
        let payload = read_request.encode_to_vec();
        async move {
            let mut flight = FlightServiceClient::new(channel(gateway_addr).await);
            let mut request = Request::new(Action {
                r#type: "rtdb.store.v1.Read".into(),
                body: payload.into(),
            });
            request.metadata_mut().insert("x-xtdb-database", DATABASE.parse().unwrap());
            request.metadata_mut().insert("authorization", bearer.parse().unwrap());
            request
                .metadata_mut()
                .insert(RETAINED_STORE_WATCH_HEADER, "1".parse().unwrap());
            let mut stream = match flight.do_action(request).await {
                Ok(response) => response.into_inner(),
                Err(status) => return (Vec::new(), Some(status)),
            };
            let mut bodies = Vec::new();
            loop {
                match stream.message().await {
                    Ok(Some(item)) => bodies.push(item.body),
                    Ok(None) => return (bodies, None),
                    Err(status) => return (bodies, Some(status)),
                }
            }
        }
    });

    tokio::time::timeout(Duration::from_secs(5), gate.wait_paused())
        .await
        .unwrap();
    node1.node.detach_local(DATABASE.into()).await.unwrap();
    gate.release();

    let (bodies, status) = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(bodies.is_empty());
    let status = status.expect("invalidated attachment must refuse the paused reply");
    assert_eq!(status.code(), Code::Unavailable);

    gateway_stop.cancel();
    gateway_task.await.unwrap().unwrap();
    node1.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_store_reply_keeps_purge_floor_blocked_until_exact_receiver_drains() {
    let secret = Arc::new(CellSecret::new(&[12; 32]).unwrap());
    let directory: Arc<dyn Directory> = MemoryDirectory::new();
    let clock = SharedClock::wall_now();
    let journal = MemoryJournal::default();
    let store = Arc::new(MemoryStore::default());
    let kms = Arc::new(LocalKms::new({
        let clock = clock.clone();
        move || clock.micros()
    }));
    let installation = Uuid::from_u128(0x202);
    let incarnation = *installation.as_bytes();
    let stream_id = reference_genesis(installation).stream_id();

    let writer1_ip = IpAddr::from([127, 0, 0, 1]);
    let mut db1 = open_multi_database(
        installation,
        writer1_ip,
        Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
        Arc::clone(&store),
        Arc::clone(&kms),
        clock.clone(),
    );
    db1.create().await.unwrap();
    db1.tick(&BTreeSet::from([writer1_ip])).await.unwrap();

    let node1 = NodeFixture::start("node-1", Arc::clone(&secret), &directory, clock.clone(), false).await;
    node1.attach(installation, 1, db1).await;

    let mut deployment = DeploymentRecord::new(DATABASE, "acme", 0);
    deployment.id = installation.to_string();
    deployment.holder = Some(node1.member_id.clone());
    deployment.epoch = 1;
    let deployment = directory.create_deployment(deployment).await.unwrap();

    let gateway_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway_addr = gateway_listener.local_addr().unwrap();
    let gateway_stop = CancellationToken::new();
    let gateway_task = tokio::spawn(flight_gateway::serve(
        gateway_listener,
        Arc::clone(&directory),
        GatewayOptions::new(Arc::clone(&secret)),
        gateway_stop.clone(),
    ));

    let session_a = handshake_enrolled(gateway_addr).await;
    let session_b = handshake_enrolled(gateway_addr).await;

    let retained_payload = vec![b'R'; 3 * 1024 * 1024];
    let old = append_value(
        gateway_addr,
        &session_a.bearer,
        incarnation,
        0,
        1,
        b"a",
        retained_payload.clone(),
    )
    .await;
    let current = append_value(
        gateway_addr,
        &session_a.bearer,
        incarnation,
        old,
        2,
        b"a",
        b"replacement".to_vec(),
    )
    .await;
    let writer_fence = claim_writer(
        gateway_addr,
        &session_a.bearer,
        incarnation,
        1,
        [2; 16],
        [3; 16],
    )
    .await;
    let since = writer_fence.generation;
    let hold_key = retain_version(
        gateway_addr,
        &session_a.bearer,
        incarnation,
        old,
        clock.micros() + 60_000_000,
    )
    .await;

    let (response, h2_driver) = send_raw_h2_retained_read(
        gateway_addr,
        &session_a.bearer,
        read_action_grpc_frame(incarnation, old, hold_key.clone()),
        16 * 1024,
    )
    .await;
    let mut body = response.into_body();
    let mut collected = Vec::new();
    let first_chunk = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert!(!first_chunk.is_empty());
    collected.extend_from_slice(&first_chunk);
    assert!(collected.len() < retained_payload.len());

    release_version(gateway_addr, &session_a.bearer, incarnation, hold_key.clone()).await;
    let blocked = purge_floor(
        gateway_addr,
        &session_a.bearer,
        incarnation,
        since,
        current,
        writer_fence.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(blocked.code(), Code::Aborted);
    assert_eq!(
        error_code(&blocked).as_deref(),
        Some("rtdb.store/purge-retention")
    );

    let journal2 = Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:2")));
    journal2.seal(stream_id, Epoch(2)).await.unwrap();
    clock.advance(2 * LEASE_MICROS);
    let writer2_ip = IpAddr::from([127, 0, 0, 2]);
    let mut db2 = open_multi_database(
        installation,
        writer2_ip,
        journal2,
        Arc::clone(&store),
        Arc::clone(&kms),
        clock.clone(),
    );
    db2.tick(&BTreeSet::from([writer2_ip])).await.unwrap();

    let node2 = NodeFixture::start("node-2", Arc::clone(&secret), &directory, clock.clone(), false).await;
    node2.attach(installation, 2, db2).await;

    let mut next_deployment = deployment;
    next_deployment.holder = Some(node2.member_id.clone());
    next_deployment.epoch = 2;
    assert!(matches!(
        directory
            .replace_deployment(next_deployment.clone(), next_deployment.version)
            .await,
        ReplaceOutcome::Applied(_)
    ));

    let mut pending_exact_close = tokio::spawn({
        let ticket = session_a.drain_ticket.clone();
        async move { close_with_drain_ticket(gateway_addr, &ticket).await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut pending_exact_close)
            .await
            .is_err()
    );

    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .unwrap()
    {
        let frame = frame.unwrap();
        if let Some(data) = frame.data_ref() {
            collected.extend_from_slice(data);
        }
    }
    drop(body);
    let reply = decode_single_read_reply(&collected);
    assert_eq!(reply.at, old);
    assert_eq!(reply.pages[0].entries[0].value.as_deref(), Some(retained_payload.as_slice()));
    h2_driver.abort();

    let exact_close = tokio::time::timeout(Duration::from_secs(5), pending_exact_close)
        .await
        .unwrap()
        .unwrap();

    let session_c = handshake_enrolled(gateway_addr).await;
    let blocked = purge_floor(
        gateway_addr,
        &session_c.bearer,
        incarnation,
        since,
        current,
        writer_fence.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(blocked.code(), Code::Aborted);
    assert_eq!(
        error_code(&blocked).as_deref(),
        Some("rtdb.store/purge-retention")
    );

    let wrong_close = close_with_drain_ticket(gateway_addr, &session_b.drain_ticket).await;
    let _ = drain_watch(
        gateway_addr,
        &session_c.bearer,
        incarnation,
        hold_key.clone(),
        wrong_close.store_watch_drain,
    )
    .await;
    let still_blocked = purge_floor(
        gateway_addr,
        &session_c.bearer,
        incarnation,
        since,
        current,
        writer_fence.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(still_blocked.code(), Code::Aborted);
    assert_eq!(
        error_code(&still_blocked).as_deref(),
        Some("rtdb.store/purge-retention")
    );

    let drained = drain_watch(
        gateway_addr,
        &session_c.bearer,
        incarnation,
        hold_key.clone(),
        exact_close.store_watch_drain,
    )
    .await;
    assert_eq!(drained.key, Some(hold_key));

    let purged = purge_floor(
        gateway_addr,
        &session_c.bearer,
        incarnation,
        since,
        current,
        writer_fence,
    )
    .await
    .unwrap();
    assert_eq!(purged.keep_from, Some(current));

    gateway_stop.cancel();
    gateway_task.await.unwrap().unwrap();
    node2.stop().await;
    node1.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_flight_socket_withholds_protected_retained_bytes_past_hold_deadline() {
    let secret = Arc::new(CellSecret::new(&[13; 32]).unwrap());
    let directory: Arc<dyn Directory> = MemoryDirectory::new();
    let clock = SharedClock::wall_now();
    let journal = MemoryJournal::default();
    let store = Arc::new(MemoryStore::default());
    let kms = Arc::new(LocalKms::new({
        let clock = clock.clone();
        move || clock.micros()
    }));
    let installation = Uuid::from_u128(0x303);
    let incarnation = *installation.as_bytes();

    let writer_ip = IpAddr::from([127, 0, 0, 1]);
    let mut db = open_multi_database(
        installation,
        writer_ip,
        Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
        Arc::clone(&store),
        Arc::clone(&kms),
        clock.clone(),
    );
    db.create().await.unwrap();
    db.tick(&BTreeSet::from([writer_ip])).await.unwrap();

    let node1 = NodeFixture::start("node-1", Arc::clone(&secret), &directory, clock.clone(), false).await;
    node1.attach(installation, 1, db).await;

    let mut deployment = DeploymentRecord::new(DATABASE, "acme", 0);
    deployment.id = installation.to_string();
    deployment.holder = Some(node1.member_id.clone());
    deployment.epoch = 1;
    directory.create_deployment(deployment).await.unwrap();

    let gateway_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway_addr = gateway_listener.local_addr().unwrap();
    let gateway_stop = CancellationToken::new();
    let gateway_task = tokio::spawn(flight_gateway::serve(
        gateway_listener,
        Arc::clone(&directory),
        GatewayOptions::new(Arc::clone(&secret)),
        gateway_stop.clone(),
    ));

    let session = handshake_enrolled(gateway_addr).await;

    let control_value = b"visible-before-deadline".to_vec();
    let control_v = append_value(
        gateway_addr,
        &session.bearer,
        incarnation,
        0,
        1,
        b"a",
        control_value.clone(),
    )
    .await;
    let marker = b"PROTECTED-RETAINED-SECRET-BYTES!";
    let protected_payload: Vec<u8> = marker.iter().copied().cycle().take(3 * 1024 * 1024).collect();
    let old = append_value(
        gateway_addr,
        &session.bearer,
        incarnation,
        control_v,
        2,
        b"a",
        protected_payload,
    )
    .await;
    let _current = append_value(
        gateway_addr,
        &session.bearer,
        incarnation,
        old,
        3,
        b"a",
        b"overwritten".to_vec(),
    )
    .await;

    let control_hold = retain_version(
        gateway_addr,
        &session.bearer,
        incarnation,
        control_v,
        clock.micros() + 10_000_000,
    )
    .await;
    let (control_response, control_driver) = send_raw_h2_retained_read(
        gateway_addr,
        &session.bearer,
        read_action_grpc_frame(incarnation, control_v, control_hold),
        5,
    )
    .await;
    let mut control_body = control_response.into_body();
    let mut control_bytes = Vec::new();
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), control_body.frame())
        .await
        .unwrap()
    {
        let frame = frame.unwrap();
        if let Some(data) = frame.data_ref() {
            control_bytes.extend_from_slice(data);
        }
    }
    let control_reply = decode_single_read_reply(&control_bytes);
    assert_eq!(control_reply.at, control_v);
    assert_eq!(
        control_reply.pages[0].entries[0].value.as_deref(),
        Some(control_value.as_slice())
    );
    control_driver.abort();

    let hold_duration = Duration::from_millis(350);
    let short_hold = retain_version(
        gateway_addr,
        &session.bearer,
        incarnation,
        old,
        clock.micros() + hold_duration.as_micros() as i64,
    )
    .await;
    let deadline = Instant::now() + hold_duration;
    let (stalled_response, stalled_driver) = send_raw_h2_retained_read(
        gateway_addr,
        &session.bearer,
        read_action_grpc_frame(incarnation, old, short_hold),
        5,
    )
    .await;
    let mut stalled_body = stalled_response.into_body();

    tokio::time::sleep_until((deadline + Duration::from_millis(200)).into()).await;

    let mut received = Vec::new();
    let mut saw_error = false;
    let mut saw_ok_trailers = false;
    loop {
        match tokio::time::timeout(Duration::from_secs(5), stalled_body.frame())
            .await
            .unwrap()
        {
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    received.extend_from_slice(data);
                }
                if let Some(trailers) = frame.trailers_ref()
                    && trailers.get("grpc-status").is_some_and(|status| status == "0")
                {
                    saw_ok_trailers = true;
                }
            }
            Some(Err(_)) => {
                saw_error = true;
                break;
            }
            None => break,
        }
    }
    stalled_driver.abort();

    assert!(saw_error);
    assert!(!saw_ok_trailers);
    assert!(received.len() <= 5);
    assert!(!received.windows(marker.len()).any(|window| window == marker));

    gateway_stop.cancel();
    gateway_task.await.unwrap().unwrap();
    node1.stop().await;
}
