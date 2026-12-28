//! The placed-Multi node the Flight suites run against: every database it serves, `rtdb` among them, is a Multi
//! writer in one test cell, attached under its name.

use rtdb_cell::seat::Seat;
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, atomic::{AtomicI64, AtomicU64, Ordering}},
    time::Duration,
};

use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
use rtdb_budget::memory::MemoryBudget;
use rtdb_adapter_feeds::read_tokens::ReadTokens;
use rtdb_flight_sql::{FlightPorts, FlightTransport};
use rtdb_adapter_services::cell::service::{CellRoutes, Observations};
use rtdb_adapter_services::data::service::{DataRoutes, RtdbService};
use rtdb_native_api::grpc::{ExactReplicaResolver, NativeService};
use rtdb_grpc::admission::AdmissionLayer;
use rtdb_session::node_runtime::{Node, NodeOptions, NodeServices};
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_session::serving::Attachment;
use bijection_effects::{WallClock, WallTime};
use crate::fixtures::hosted_cell::HostedCell;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_storage_encoding::id::TableIids;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use uuid::Uuid;

pub use rtdb_domain::names::DEFAULT_DATABASE;

pub struct Metrics;
impl CatalogMetrics for Metrics { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
pub struct TickClock(pub AtomicI64);
impl WallClock for TickClock { fn now(&self) -> WallTime { WallTime::from_micros(self.0.fetch_add(1000, Ordering::Relaxed)) } }
pub struct ManualClock(pub AtomicI64);
impl WallClock for ManualClock { fn now(&self) -> WallTime { WallTime::from_micros(self.0.load(Ordering::Relaxed)) } }

/// The id the `generation`th database attached under `name` is created with, the same in every cell.
pub fn database_uuid(name: &str, generation: u64) -> Uuid {
    let digest = Sha256::new().chain_update(b"rtdb-flight-fixture\0").chain_update(name).chain_update(generation.to_be_bytes()).finalize();
    Uuid::from_bytes(digest[..16].try_into().expect("a digest has 16 bytes"))
}

/// The id of the first database attached under `name`, known before the fixture starts.
pub fn database_id(name: &str) -> [u8; 16] { *database_uuid(name, 0).as_bytes() }

pub type StartFuture<'a> = Pin<Box<dyn Future<Output = Running> + Send + 'a>>;

/// What a restart opens again: the node's options, its listener's configuration and the root password.
#[derive(Clone)]
struct Setup {
    password: Option<String>, transport: FlightTransport, ports: FlightPorts, options: NodeOptions, tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    /// The gRPC services the listener serves beside Flight SQL, behind their admission; absent, it serves none. A fixture
    /// serves `rtdb.v1.Rtdb` unless it names its gRPC services.
    grpc: Option<Grpc>,
    /// The node's side indexes, where they are not the default ones.
    side_indexes: Option<Arc<rtdb_query::SideIndexes>>,
    /// What the node, the cell and the network run on; absent, the system's.
    effects: Option<rtdb_effects::Effects>,
}

/// The gRPC services a fixture's listener serves beside Flight SQL, as the host runtime serves them.
#[derive(Clone, Default)]
pub struct Grpc {
    /// `rtdb.v1.Rtdb`; absent, the service is not served.
    pub native: Option<Native>,
    /// The routes `rtdb.v1.Rtdb` serves; absent, the service is not served.
    pub data: Option<DataRoutes>,
    /// The routes `rtdb.admin.v1.Admin` serves; absent, the service is not served.
    pub cell: Option<CellRoutes>,
    /// What `rtdb.admin.v1.Admin` administers databases through; absent, the service is not served.
    pub admin: Option<rtdb_adapter_services::admin::AdminRoutes>,
    /// The trusted issuer for database bearers.
    pub trust_roots: Option<Arc<dyn rtdb_auth::PolicyLookup>>,
    /// A cell realm whose recorded configured policy this fixture serves.
    pub configured_realm: Option<rtdb_domain::names::CellName>,
    pub tls: Option<rustls::ServerConfig>,
    pub auth: Option<AuthConfig>,
    /// The identity provider that `auth` names; absent, the node reaches none.
    pub issuer: Option<Arc<rtdb_auth::test_issuer::TestIssuer>>,
}

/// What `rtdb.v1.Rtdb` serves beside this node's catalog.
#[derive(Clone, Default)]
pub struct Native {
    /// The exact replicas it reads the databases this node does not write on.
    pub exact_replicas: Option<Arc<dyn ExactReplicaResolver>>,
    /// The key bindings of its cell; absent, the node stands outside a cell.
    pub key_births: Option<Arc<dyn rtdb_session::key_births::KeyBirths>>,
}

struct Placed { id: Uuid, serving: Arc<Attachment>, seat: Arc<Seat> }

/// Every name the fixture has attached: how many databases it has created under it, and the one attached now.
#[derive(Default)]
struct Names(BTreeMap<String, (u64, Option<Placed>)>);

/// The node's session host over the test pool's one session-state keyring, which a restart keeps.
pub fn pool_sessions(node: &Node) -> rtdb_session::host::SessionHost {
    let keyring = rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x46; 32]));
    rtdb_session::host::SessionHost::new(node.clone(), Arc::new(keyring))
}

pub struct Running {
    pub node: Node,
    node_task: JoinHandle<Result<()>>,
    pub server: FlightServer,
    server_task: JoinHandle<Result<()>>,
    pub clock: Arc<ManualClock>,
    pub cell: Arc<HostedCell>,
    /// The clock the node and the cell read, which a restart keeps.
    node_clock: Arc<TickClock>,
    setup: Setup,
    names: Mutex<Names>,
    /// The directory version the next attachment is placed at, and the writer node it opens on.
    attachments: AtomicU64,
}

impl Running {
    // Each wrapper hands back the boxed start future: nested async frames each reserve the whole start state in debug builds and overflow the test thread's stack.
    pub fn start<'a>(password: Option<&'a str>, transport: FlightTransport) -> StartFuture<'a> { Self::start_with_placements(password, transport, &[]) }
    pub fn start_with_placements<'a>(password: Option<&'a str>, transport: FlightTransport, placements: &'a [&'a str]) -> StartFuture<'a> {
        Self::start_with_tracer(password, transport, placements, None)
    }
    pub fn start_with_ports<'a>(password: Option<&'a str>, transport: FlightTransport, ports: FlightPorts, placements: &'a [&'a str]) -> StartFuture<'a> {
        Self::start_with_ports_and_options(password, transport, ports, placements, None, NodeOptions::default())
    }
    pub fn start_with_tracer<'a>(password: Option<&'a str>, transport: FlightTransport, placements: &'a [&'a str], tracer: Option<Arc<dyn rtdb_observe::Tracer>>) -> StartFuture<'a> {
        Self::start_with_ports_and_options(password, transport, FlightPorts::default(), placements, tracer, NodeOptions::default())
    }
    /// `options` is the node's.
    pub fn start_with_ports_and_options<'a>(password: Option<&'a str>, transport: FlightTransport, ports: FlightPorts, placements: &'a [&'a str], tracer: Option<Arc<dyn rtdb_observe::Tracer>>, options: NodeOptions) -> StartFuture<'a> {
        let grpc = Some(Grpc { native: Some(Native::default()), ..Grpc::default() });
        Self::start_setup(Setup { password: password.map(str::to_owned), transport, ports, options, tracer, grpc, side_indexes: None, effects: None }, placements, std::convert::identity)
    }
    /// Also serves `rtdb.v1.Rtdb` over `data` on the listener, behind its gRPC admission, as the host runtime does.
    pub fn start_with_data<'a>(password: Option<&'a str>, transport: FlightTransport, ports: FlightPorts, data: DataRoutes, placements: &'a [&'a str]) -> StartFuture<'a> {
        Self::start_with_grpc(password, transport, ports, Grpc { data: Some(data), ..Grpc::default() }, placements)
    }
    /// Also serves `rtdb.v1.Rtdb` on the listener, behind its gRPC admission, as the host runtime does.
    pub fn start_native<'a>(password: Option<&'a str>, transport: FlightTransport, native: Native, placements: &'a [&'a str]) -> StartFuture<'a> {
        Self::start_with_grpc(password, transport, FlightPorts::default(), Grpc { native: Some(native), ..Grpc::default() }, placements)
    }
    /// Also serves the gRPC services `grpc` names on the listener, behind their admission, as the host runtime does.
    pub fn start_with_grpc<'a>(password: Option<&'a str>, transport: FlightTransport, ports: FlightPorts, grpc: Grpc, placements: &'a [&'a str]) -> StartFuture<'a> {
        Self::start_with_grpc_in_cell(password, transport, ports, grpc, placements, std::convert::identity)
    }
    pub fn start_with_grpc_in_cell<'a>(
        password: Option<&'a str>, transport: FlightTransport, ports: FlightPorts, grpc: Grpc, placements: &'a [&'a str],
        configure_cell: fn(HostedCell) -> HostedCell,
    ) -> StartFuture<'a> {
        let setup = Setup { password: password.map(str::to_owned), transport, ports, options: NodeOptions::default(), tracer: None, grpc: Some(grpc), side_indexes: None, effects: None };
        Self::start_setup(setup, placements, configure_cell)
    }
    pub fn start_with_side_indexes<'a>(side_indexes: rtdb_query::SideIndexes) -> StartFuture<'a> {
        let setup = Setup {
            password: None, transport: FlightTransport::default(), ports: FlightPorts::default(), options: NodeOptions::default(),
            tracer: None, grpc: None, side_indexes: Some(Arc::new(side_indexes)), effects: None,
        };
        Self::start_setup(setup, &[], std::convert::identity)
    }
    /// Runs all of it, its network included, on the virtual time of `effects`.
    pub fn start_simulated<'a>(effects: rtdb_effects::Effects, side_indexes: rtdb_query::SideIndexes) -> StartFuture<'a> {
        let setup = Setup {
            password: None, transport: FlightTransport::default(), ports: FlightPorts::default(), options: NodeOptions::default(),
            tracer: None, grpc: None, side_indexes: Some(Arc::new(side_indexes)), effects: Some(effects),
        };
        Self::start_setup(setup, &[], std::convert::identity)
    }
    fn start_setup<'a>(setup: Setup, placements: &'a [&'a str], configure_cell: fn(HostedCell) -> HostedCell) -> StartFuture<'a> {
        Box::pin(async move {
            let node_clock = Arc::new(TickClock(AtomicI64::new(1_000_000)));
            let read = Arc::new({
                let clock = Arc::clone(&node_clock);
                move || Timestamp(clock.now().as_micros())
            });
            let cell = match &setup.effects {
                Some(effects) => HostedCell::simulated(read, effects, crate::fixtures::hosted_cell::DEFAULT_MEMORY_BYTES, None),
                None => HostedCell::new(read),
            };
            let cell = Arc::new(configure_cell(cell));
            let running = Self::open(setup, cell, node_clock, Names::default()).await;
            for name in std::iter::once(DEFAULT_DATABASE).chain(placements.iter().copied().filter(|name| *name != DEFAULT_DATABASE)) {
                running.attach(name).await;
            }
            running
        })
    }

    async fn open(setup: Setup, cell: Arc<HostedCell>, ticks: Arc<TickClock>, names: Names) -> Self {
        let node_clock: Arc<dyn WallClock> = ticks.clone();
        let auth_config = setup.grpc.as_ref().and_then(|grpc| grpc.auth.clone()).unwrap_or_else(|| match setup.password.as_deref() {
            Some(password) => {
                let rights = RightSet::only(Right::Read).with(Right::Write);
                AuthConfig::UserList {
                    users: [(rtdb_auth::ROOT_USERNAME.into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt(password, rtdb_effects::system::entropy().as_ref()).unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
                    rules: vec![MethodRule::any(Method::Password)],
                    grants: [(rtdb_auth::ROOT_USERNAME.into(), [("*".into(), PolicyGrant::rights(rights).with_control().unwrap())].into())].into(),
                }
            },
            None => AuthConfig::InsecureLocalRoot,
        });
        let configured_tls = setup.grpc.as_ref().and_then(|grpc| grpc.tls.clone());
        let fixture_tls = (configured_tls.is_none()
            && matches!(&auth_config, AuthConfig::SingleRootUser { .. } | AuthConfig::UserList { .. } | AuthConfig::OpenIdConnect(_)))
            .then(FixtureTls::new);
        let tls = configured_tls.or_else(|| fixture_tls.as_ref().map(|tls| tls.server.as_ref().clone()));
        let memory = MemoryBudget::new(64 << 20);
        let monotonic = setup.effects.as_ref().map_or_else(rtdb_effects::system::monotonic, |effects| Arc::clone(effects.monotonic()));
        let auth = match setup.grpc.as_ref().and_then(|grpc| grpc.configured_realm.as_ref().map(|realm| (grpc, realm))) {
            Some((grpc, realm)) => Authenticator::open_in_cell(
                auth_config, memory, monotonic, rtdb_effects::system::entropy().as_ref(), None, realm.clone(),
                grpc.trust_roots.clone().expect("a configured realm has recorded policy roots"),
            ).await,
            None => {
                let issuer = setup.grpc.as_ref().and_then(|grpc| grpc.issuer.clone());
                let transport = issuer.map(|http| rtdb_auth::OidcTransport { http, wall: Arc::clone(&node_clock) });
                Authenticator::open(auth_config, memory, monotonic, transport).await
            }
        }.unwrap();
        let mut services = NodeServices { clock: node_clock.clone(), tracer: setup.tracer.clone(),
            ..crate::fixtures::node::local_services(Arc::new(Metrics)) };
        if let Some(side_indexes) = &setup.side_indexes { services.side_indexes = Arc::clone(side_indexes); }
        if let Some(effects) = &setup.effects {
            services.monotonic = Arc::clone(effects.monotonic());
            services.entropy = Some(Arc::clone(effects.entropy()));
            services.cpu = effects.cpu().cloned();
        }
        let (node, driver) = crate::fixtures::node::open(setup.options.clone(), services).await.unwrap(); let node_task = tokio::spawn(driver.run());
        let node = match setup.grpc.as_ref().and_then(|grpc| grpc.native.as_ref()?.key_births.clone()) {
            Some(births) => node.with_key_births(births),
            None => node,
        };
        let transport = setup.transport.clone();
        let maximum_concurrent_calls = transport.maximum_concurrent_calls;
        let page_token_ttl = transport.page_token_ttl;
        let clock = Arc::new(ManualClock(AtomicI64::new(0)));
        let mut ports = setup.ports.clone();
        if let Some(roots) = setup.grpc.as_ref().and_then(|grpc| grpc.trust_roots.clone()) {
            ports.bearers = Some(rtdb_auth::bearer::BearerAdmission::new(auth.clone(), roots));
        }
        let sessions = pool_sessions(&node);
        let memory_network = setup.effects.as_ref().map(|_| Arc::new(rtdb_net::MemoryNetwork::new(node.monotonic())));
        let (mut server, driver, listener) = match &memory_network {
            Some(network) => bind_flight_on(network.as_ref(), rtdb_net::NetAddress::memory("flight"), transport, ports, sessions.clone(), auth.clone(), clock.clone(), tls).await,
            None => bind_flight(transport, ports, sessions.clone(), auth.clone(), clock.clone(), tls).await,
        }.unwrap();
        server.memory_network = memory_network;
        server.fixture_tls = fixture_tls;
        // `rtdb.v1.Rtdb`, `rtdb.v1.Rtdb`, `rtdb.admin.v1.Admin` and `rtdb.admin.v1.Admin` share the gRPC listener
        // with Flight SQL, routed by path, behind the shared gRPC admission.
        let mut router = rtdb_grpc::router::GrpcPathRouter::new(node.monotonic());
        if let Some(grpc) = setup.grpc.clone() {
            let admission = AdmissionLayer::new(
                auth, grpc.trust_roots, node.memory(), node.monotonic(), Arc::clone(node.clock()),
                node.cancellation().child_token(), maximum_concurrent_calls,
            );
            let data = if grpc.data.is_some() || grpc.native.is_some() {
                let routes = grpc.data.unwrap_or(rtdb_adapter_services::data::service::DataRoutes::Catalog);
                let service = RtdbService::new(node.serving_catalog(), node.monotonic(), Arc::clone(node.clock()), routes,
                    admission.bearers().cloned(), std::time::Duration::from_secs(300));
                Some(if let Some(native) = grpc.native {
                    let sql = NativeService::new(sessions.clone(), page_token_ttl);
                    service.with_statements(match native.exact_replicas {
                        Some(resolver) => sql.with_exact_replicas(resolver),
                        None => sql,
                    })
                } else { service })
            } else { None };
            let observations = grpc.cell.map(Observations::new);
            let directory = observations.as_ref().map(|calls| admission.admit(rtdb_adapter_services::verbs::peer_directory(calls)));
            let admin = grpc.admin.or_else(|| (data.is_some() || observations.is_some()).then(Default::default)).map(|mut routes| {
                routes.retention = data.clone();
                let admin = rtdb_adapter_services::admin::AdminService::new(routes);
                admission.admit(admin)
            });
            let data = data.map(|data| admission.admit(data));
            for service in [data, directory, admin].into_iter().flatten() {
                router.register_admitted(service);
            }
        }
        let server_task = tokio::spawn(run_flight(server.clone(), driver, listener, router));
        Self { node, node_task, server, server_task, clock, cell, node_clock: ticks, setup, names: Mutex::new(names), attachments: AtomicU64::new(1) }
    }

    /// Creates a database in the cell and attaches its writer under `name`, a database no earlier attachment under
    /// `name` has written to.
    pub async fn attach(&self, name: &str) {
        let generation = {
            let mut names = self.names.lock().unwrap();
            let (created, attached) = names.0.entry(name.to_owned()).or_default();
            assert!(attached.is_none(), "{name} is attached");
            *created += 1;
            *created - 1
        };
        let id = database_uuid(name, generation);
        self.cell.create(id).await;
        self.place(name, id).await;
    }

    /// Opens a writer of `id` on the next node and attaches it under `name`.
    async fn place(&self, name: &str, id: Uuid) {
        let version = self.attachments.fetch_add(1, Ordering::Relaxed);
        let node = u8::try_from(version).expect("fewer than 256 attachments");
        let seat = Arc::new(Seat::new(self.cell.writer(id, node).await));
        let serving = Arc::new(Attachment::new(
            rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&self.cell.memory)).with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)
                .with_capability_scope("pool".into(), id.as_bytes().to_vec()),
        ));
        let permit = self.node.try_reserve_attachment_open().unwrap().expect("a placed open slot");
        let placement = AttachmentGeneration { database: id.into(), writer_epoch: version };
        self.node.attach_hosted(name.to_owned(), Arc::clone(&serving), placement, permit).await.unwrap();
        self.names.lock().unwrap().0.get_mut(name).expect("a created name").1 = Some(Placed { id, serving, seat });
    }

    /// Detaches `name` and closes its writer.
    pub async fn detach(&self, name: &str) {
        self.node.detach_local(name.to_owned()).await.unwrap();
        let placed = self.names.lock().unwrap().0.get_mut(name).and_then(|(_, attached)| attached.take()).expect("an attached name");
        placed.seat.shutdown().await.unwrap();
    }

    fn placed<T>(&self, name: &str, read: impl FnOnce(&Placed) -> T) -> T {
        read(self.names.lock().unwrap().0.get(name).and_then(|(_, attached)| attached.as_ref()).unwrap_or_else(|| panic!("{name} is not attached")))
    }

    pub fn uuid(&self, name: &str) -> Uuid { self.placed(name, |placed| placed.id) }

    pub fn database_id(&self, name: &str) -> [u8; 16] { *self.uuid(name).as_bytes() }

    /// Moves the clock the node and the cell read.
    #[allow(dead_code)]
    pub fn advance(&self, by: Duration) {
        self.node_clock.0.fetch_add(i64::try_from(by.as_micros()).unwrap(), Ordering::Relaxed);
    }

    pub fn seat(&self, name: &str) -> Arc<Seat> { self.placed(name, |placed| Arc::clone(&placed.seat)) }

    pub fn serving(&self, name: &str) -> Arc<Attachment> { self.placed(name, |placed| Arc::clone(&placed.serving)) }

    pub fn token_authority(&self, name: &str) -> ReadTokens { self.serving(name).placed().read_tokens() }

    /// The identity keys of `table` in `name` at its writer's head.
    pub async fn iids(&self, name: &str, table: &TableRef) -> TableIids {
        self.seat(name).maintenance().applied_head().await.unwrap().snapshot().iids(table)
    }

    /// Flushes `name`'s head into a published root, so later reads find its rows in published files.
    pub async fn flush(&self, name: &str) {
        self.seat(name).maintenance().retained_root(None).await.unwrap();
    }

    /// Runs every compaction `name`'s root offers, as its job loop would.
    pub async fn compact(&self, name: &str) {
        self.seat(name).maintenance().compact_once(self.cell.jobs()).await.unwrap();
    }

    /// Stops the listener and the node and opens both again over the same cell, each database reopened by a writer on
    /// another node under its name.
    pub fn restart(self) -> StartFuture<'static> {
        Box::pin(async move {
            let setup = self.setup.clone();
            let cell = Arc::clone(&self.cell);
            let ticks = Arc::clone(&self.node_clock);
            let (names, attachments) = self.stop_keeping().await;
            let reopened: Vec<_> = names.0.iter()
                .filter_map(|(name, (_, attached))| attached.as_ref().map(|placed| (name.clone(), placed.id))).collect();
            let names = Names(names.0.into_iter().map(|(name, (created, _))| (name, (created, None))).collect());
            let running = Self::open(setup, cell, ticks, names).await;
            running.attachments.store(attachments, Ordering::Relaxed);
            for (name, id) in reopened { running.place(&name, id).await; }
            running
        })
    }

    pub async fn stop(self) { self.stop_keeping().await; }

    /// Stops the listener, the writers and the node, and answers the names and the next attachment's version.
    async fn stop_keeping(self) -> (Names, u64) {
        self.server.shutdown(); tokio::time::timeout(Duration::from_secs(10), self.server_task).await.unwrap().unwrap().unwrap();
        assert!(self.server.status().stopped); assert_eq!(self.server.status().active_calls, 0);
        let names = self.names.into_inner().unwrap();
        for (_, attached) in names.0.values() {
            if let Some(placed) = attached { placed.seat.shutdown().await.unwrap(); }
        }
        self.node.shutdown(); tokio::time::timeout(Duration::from_secs(10), self.node_task).await.unwrap().unwrap().unwrap();
        (names, self.attachments.into_inner())
    }
}

/// The node's gRPC listener with the Flight SQL service mounted on it.
#[derive(Clone)]
pub struct FlightServer {
    pub grpc: rtdb_grpc::server::ServerHandle,
    pub flight: rtdb_flight_sql::ServerHandle,
    address: rtdb_net::NetAddress,
    fixture_tls: Option<FixtureTls>,
    /// The network that the listener is bound on, where that is not the host's.
    memory_network: Option<Arc<rtdb_net::MemoryNetwork>>,
}

impl FlightServer {
    pub fn address(&self) -> &rtdb_net::NetAddress { &self.address }
    /// Opens a fixture channel over the listener's selected transport.
    pub async fn channel(&self) -> tonic::transport::Channel {
        use rtdb_net::{Network, TcpNetwork};
        use tonic::transport::Channel;

        if let Some(network) = &self.memory_network {
            let (network, address) = (Arc::clone(network), self.address().clone());
            return Channel::from_static("http://flight.fixture").connect_with_connector(tower::service_fn(move |_: http::Uri| {
                let (network, address) = (Arc::clone(&network), address.clone());
                async move {
                    let stream = network.dial(&address, Duration::from_secs(5)).await.map_err(std::io::Error::other)?;
                    Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
                }
            })).await.unwrap();
        }
        let endpoint = Channel::from_shared(format!("http://{}", self.address())).unwrap();
        let Some(tls) = self.fixture_tls.as_ref().map(|tls| tls.client.clone()) else { return endpoint.connect().await.unwrap() };
        let address = self.address().clone();
        endpoint.connect_with_connector(tower::service_fn(move |_: http::Uri| {
            let address = address.clone();
            let tls = Arc::clone(&tls);
            async move {
                let timeout = Duration::from_secs(5);
                let network = TcpNetwork::new(rtdb_effects::system::monotonic());
                let stream = network.dial(&address, timeout).await.map_err(std::io::Error::other)?;
                let name = FLIGHT_TLS_NAME.try_into().expect("the fixture DNS name");
                let stream = stream.secure_client(name, tls, timeout).await.map_err(std::io::Error::other)?;
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
            }
        })).await.unwrap()
    }
    pub fn status(&self) -> rtdb_flight_sql::service::ServerStatus { self.flight.status() }
    pub fn shutdown(&self) { self.grpc.shutdown(); self.flight.shutdown(); }
    /// Opens a fixture peer stream with the transport the receiving listener requires.
    #[allow(dead_code)]
    pub async fn relay(&self, origin: rtdb_grpc::origin::RequestOrigin) -> Result<rtdb_identity::network_caps::CellChannel> {
        use rtdb_net::{Acceptance, NetAddress, NetStream};

        let (near, far) = tokio::io::duplex(16 << 10);
        let endpoint = |stream| NetStream::plain(stream, NetAddress::memory("pool-relay"), rtdb_effects::system::monotonic());
        let (near, far) = (endpoint(near), endpoint(far));
        use rtdb_domain::names::NodeId;
        use rtdb_identity::{NodeIdentity, PeerPolicy, UrnSubjectCodec, Usage, local::LocalAuthority, network_caps::CellAdmission};
        use rtdb_identity_records::{NodeSubject, PoolAddress};
        let wall = rtdb_effects::system::wall();
        let ca = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(300), UrnSubjectCodec::logkeeper())?;
        let pool = PoolAddress::new("cell", "pool")?;
        let now = wall.now().to_system_time().unwrap();
        let node = |n| ca.caller(NodeSubject::member(NodeId::new(Uuid::from_u128(n)).unwrap(), pool.clone()));
        let caller = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &node(1), ca.trust(), now).await?;
        let server = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &node(2), ca.trust(), now).await?;
        let client = caller.client_config(PeerPolicy::Cell(pool.cell.clone()))?;
        let acceptance = Acceptance::Tls(server.server_config(PeerPolicy::Cell(pool.cell.clone()))?);
        let within = Duration::from_secs(5);
        let (near, far) = tokio::try_join!(
            near.secure_client("rtdb-peer".try_into().unwrap(), client, within),
            far.secure_server(&acceptance, within),
        )?;
        let near = CellAdmission::new(caller, wall).admit(near, Usage::Server)?;
        self.grpc.accept_pool_relay(far, origin.proof, origin.remote)?;
        Ok(near)
    }
}

const FLIGHT_TLS_NAME: &str = "flight.fixture";

#[derive(Clone)]
struct FixtureTls {
    server: Arc<rustls::ServerConfig>,
    client: Arc<rustls::ClientConfig>,
}

impl FixtureTls {
    fn new() -> Self {
        use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

        let keys = rcgen::generate_simple_self_signed(vec![FLIGHT_TLS_NAME.to_owned()]).unwrap();
        let cert = keys.cert.der().clone();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(keys.signing_key.serialize_der()));
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions().unwrap().with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let mut client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(roots).with_no_client_auth();
        server.alpn_protocols = vec![b"h2".to_vec()];
        client.alpn_protocols = vec![b"h2".to_vec()];
        Self { server: Arc::new(server), client: Arc::new(client) }
    }
}

/// The unstarted drivers of a [`FlightServer`].
pub struct FlightDriver {
    grpc: rtdb_grpc::server::ServerDriver,
    flight: rtdb_flight_sql::ServerDriver,
}

/// Binds a loopback gRPC listener, plain or under development `tls`, with Flight SQL ready to mount on its router.
pub async fn bind_flight(
    transport: FlightTransport,
    ports: FlightPorts,
    sessions: rtdb_session::host::SessionHost,
    auth: Arc<Authenticator>,
    wall: Arc<dyn bijection_effects::WallClock>,
    tls: Option<rustls::ServerConfig>,
) -> Result<(FlightServer, FlightDriver, rtdb_net::listen::Listening)> {
    let network = rtdb_net::TcpNetwork::new(sessions.monotonic());
    bind_flight_on(&network, "127.0.0.1:0".parse().unwrap(), transport, ports, sessions, auth, wall, tls).await
}

#[allow(clippy::too_many_arguments)]
async fn bind_flight_on(
    network: &dyn rtdb_net::Network, address: rtdb_net::NetAddress, transport: FlightTransport, ports: FlightPorts,
    sessions: rtdb_session::host::SessionHost, auth: Arc<Authenticator>, wall: Arc<dyn WallClock>, tls: Option<rustls::ServerConfig>,
) -> Result<(FlightServer, FlightDriver, rtdb_net::listen::Listening)> {
    use rtdb_net::{Acceptance, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};
    let mode = if let Some(mut tls) = tls {
        tls.alpn_protocols = vec![b"h2".to_vec()];
        ListenerMode::Tls { acceptance: Acceptance::Tls(Arc::new(tls)), alpn_protocols: vec![b"h2".to_vec()] }
    } else {
        ListenerMode::Plain
    };
    let clock = sessions.monotonic();
    let bound = network.bind(address).await?;
    let cancellation = sessions.node().cancellation().child_token();
    let address = bound.local_addr();
    let (grpc, grpc_driver) = rtdb_grpc::server::ServerDriver::new(cancellation);
    let (flight, flight_driver) = rtdb_flight_sql::ServerDriver::with_clock(transport, ports, sessions, auth, wall)?;
    let config = AcceptConfig { handshake_timeout: std::time::Duration::from_secs(5), ..Default::default() };
    let listener = Listening::new(bound, mode, config, Arc::new(AcceptMetrics::default()), clock, tokio_util::sync::CancellationToken::new());
    Ok((FlightServer { grpc, flight, address, fixture_tls: None, memory_network: None }, FlightDriver { grpc: grpc_driver, flight: flight_driver }, listener))
}

/// Serves `router`, with Flight SQL mounted on it, until the server shuts down, then waits for Flight SQL to drain.
pub async fn run_flight(server: FlightServer, driver: FlightDriver, listener: rtdb_net::listen::Listening, mut router: rtdb_grpc::router::GrpcPathRouter) -> Result<()> {
    let FlightDriver { grpc, flight } = driver;
    flight.register_flight(&mut router);
    let serving = async {
        let served = tokio::select! {
            result = grpc.run(router) => result,
            result = server.grpc.listen(listener) => result,
        };
        server.flight.shutdown();
        served
    };
    let (served, drained) = tokio::join!(serving, flight.run());
    served.and(drained)
}

/// A window without a limit at either end, which every request states.
#[allow(dead_code)]
pub fn any_time() -> Option<rtdb_adapter_api::v1::tables::HistoryWindow> {
    use rtdb_adapter_api::v1::tables::history_window::{End, Start};
    Some(rtdb_adapter_api::v1::tables::HistoryWindow { start: Some(Start::FromAny(Default::default())), end: Some(End::ToAny(Default::default())) })
}

/// A native retry key that names the same request for the whole run of this test process. Its horizon lies half an hour ahead.
#[allow(dead_code)]
pub fn native_retry_key(byte: u8) -> Option<rtdb_adapter_api::v1::tables::RetryKey> {
    use bijection_effects::WallClock as _;
    static HORIZON: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    let horizon_micros = *HORIZON.get_or_init(|| rtdb_effects::system::wall().now().as_micros() + 1_800_000_000);
    Some(rtdb_adapter_api::v1::tables::RetryKey { kind: Some(rtdb_adapter_api::v1::tables::retry_key::Kind::Bounded(rtdb_adapter_api::v1::tables::BoundedRetryKey {
        horizon_micros, nonce: vec![byte; 16].into(),
    })) })
}
