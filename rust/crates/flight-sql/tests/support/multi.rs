//! The placed-Multi node the Flight suites run against: every database it serves, `xtdb` among them, is a Multi
//! writer in one test cell, attached under its name.

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, atomic::{AtomicI64, AtomicU64, Ordering}},
    time::Duration,
};

use async_trait::async_trait;
use rtdb_auth::{AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport, Secret};
use rtdb_columnar::MemoryBudget;
use rtdb_crypt::tokens::TokenAuthority;
use rtdb_flight_sql::{FlightConfig, ServerDriver, ServerHandle};
use rtdb_maintenance::CollectionObserver;
use rtdb_node::{ApplicationPlacement, Clock, Membership, MultiServing, Node, NodeOptions, NodeServices, TestCell, serving::ServingDriver};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_types::{Anomaly, Result, TableIids, TableRef, Timestamp};
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use uuid::Uuid;

pub const DEFAULT_DATABASE: &str = "xtdb";

pub struct NoHttp;
#[async_trait]
impl HttpTransport for NoHttp { async fn request(&self, _: HttpRequest) -> Result<HttpResponse> { Err(Anomaly::fault("test/http", "Unexpected HTTP request")) } }
pub struct Observer;
impl CollectionObserver for Observer { fn table_failed(&self, _: Option<&TableRef>, error: &Anomaly) { panic!("Unexpected collection failure: {error}"); } }
pub struct Metrics;
impl CatalogMetrics for Metrics { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
pub struct TickClock(pub AtomicI64);
impl Clock for TickClock { fn now(&self) -> Timestamp { Timestamp(self.0.fetch_add(1000, Ordering::Relaxed)) } }
pub struct ManualClock(pub AtomicI64);
impl Clock for ManualClock { fn now(&self) -> Timestamp { Timestamp(self.0.load(Ordering::Relaxed)) } }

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
    password: Option<String>, config: FlightConfig, options: NodeOptions, tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    resources: Option<Arc<dyn rtdb_node::ResourceFactory>>,
}

struct Placed { id: Uuid, serving: Arc<MultiServing> }

/// Every name the fixture has attached: how many databases it has created under it, and the one attached now.
#[derive(Default)]
struct Names(BTreeMap<String, (u64, Option<Placed>)>);

pub struct Running {
    pub node: Node,
    node_task: JoinHandle<Result<()>>,
    pub server: ServerHandle,
    server_task: JoinHandle<Result<()>>,
    pub clock: Arc<ManualClock>,
    pub cell: Arc<TestCell>,
    /// The clock the node and the cell read, which a restart keeps.
    node_clock: Arc<TickClock>,
    setup: Setup,
    names: Mutex<Names>,
    /// The directory version the next attachment is placed at, and the writer node it opens on.
    attachments: AtomicU64,
}

impl Running {
    // Each wrapper hands back the boxed start future: nested async frames each reserve the whole start state in debug builds and overflow the test thread's stack.
    pub fn start<'a>(password: Option<&'a str>, config: FlightConfig) -> StartFuture<'a> { Self::start_with_placements(password, config, &[]) }
    pub fn start_with_placements<'a>(password: Option<&'a str>, config: FlightConfig, placements: &'a [&'a str]) -> StartFuture<'a> {
        Self::start_with_tracer(password, config, placements, None)
    }
    pub fn start_with_tracer<'a>(password: Option<&'a str>, config: FlightConfig, placements: &'a [&'a str], tracer: Option<Arc<dyn rtdb_observe::Tracer>>) -> StartFuture<'a> {
        Self::start_with_options(password, config, placements, tracer, NodeOptions::default())
    }
    /// `options` is the node's, with placed membership and no background compaction, collection or artefact work.
    pub fn start_with_options<'a>(password: Option<&'a str>, config: FlightConfig, placements: &'a [&'a str], tracer: Option<Arc<dyn rtdb_observe::Tracer>>, options: NodeOptions) -> StartFuture<'a> {
        Self::start_with_resources(password, config, placements, tracer, options, None)
    }
    /// `resources` replaces the node's native resource factory; the placed databases do not open through it.
    pub fn start_with_resources<'a>(password: Option<&'a str>, config: FlightConfig, placements: &'a [&'a str], tracer: Option<Arc<dyn rtdb_observe::Tracer>>, options: NodeOptions, resources: Option<Arc<dyn rtdb_node::ResourceFactory>>) -> StartFuture<'a> {
        let setup = Setup { password: password.map(str::to_owned), config, options, tracer, resources };
        Box::pin(async move {
            let node_clock = Arc::new(TickClock(AtomicI64::new(1_000_000)));
            let cell = Arc::new(TestCell::new(Arc::new({
                let clock = Arc::clone(&node_clock);
                move || clock.now()
            })));
            let running = Self::open(setup, cell, node_clock, Names::default()).await;
            for name in std::iter::once(DEFAULT_DATABASE).chain(placements.iter().copied().filter(|name| *name != DEFAULT_DATABASE)) {
                running.attach(name).await;
            }
            running
        })
    }

    async fn open(setup: Setup, cell: Arc<TestCell>, ticks: Arc<TickClock>, names: Names) -> Self {
        let node_clock: Arc<dyn Clock> = ticks.clone();
        let auth = Authenticator::open(AuthConfig::SingleRootUser { password: setup.password.as_deref().map(Secret::new) }, MemoryBudget::new(64 << 20), node_clock.clone(), Arc::new(NoHttp)).await.unwrap();
        let resources = setup.resources.clone().unwrap_or_else(|| Arc::new(rtdb_node::NativeResources::default()
            .with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret)).with_log_clock(Arc::new({
                let clock = node_clock.clone();
                move || Ok(clock.now())
            }))));
        let services = NodeServices { clock: node_clock.clone(), tracer: setup.tracer.clone(), resources,
            ..NodeServices::local(auth.clone(), Arc::new(Observer), auth.clone(), Arc::new(Metrics)) };
        let options = NodeOptions {
            membership: Membership::Placed, automatic_compaction: false, automatic_gc: false, automatic_artefacts: false,
            ..setup.options.clone()
        };
        let (node, driver) = Node::open(options, services).await.unwrap(); let node_task = tokio::spawn(driver.run());
        let config = FlightConfig { address: "127.0.0.1:0".parse().unwrap(), ..setup.config.clone() };
        let clock = Arc::new(ManualClock(AtomicI64::new(0)));
        let (server, driver) = ServerDriver::bind_with_clock(config, node.clone(), auth, clock.clone()).await.unwrap(); let server_task = tokio::spawn(driver.run());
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
        let serving = Arc::new(MultiServing::new(self.cell.writer(id, node).await, Arc::clone(&self.cell.memory)).with_writer_gate());
        let permit = self.node.try_reserve_placed_open().unwrap().expect("a placed open slot");
        let placement = ApplicationPlacement { installation: id, directory_epoch: version, segment: u128::from(version) };
        self.node.attach_multi(name.to_owned(), Arc::clone(&serving), placement, permit).await.unwrap();
        self.names.lock().unwrap().0.get_mut(name).expect("a created name").1 = Some(Placed { id, serving });
    }

    /// Detaches `name`, waits until its attachment has drained and closes its writer.
    pub async fn detach(&self, name: &str) {
        self.node.detach_local(name.to_owned()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.node.catalog().is_draining(name) { tokio::task::yield_now().await; }
        }).await.unwrap();
        let placed = self.names.lock().unwrap().0.get_mut(name).and_then(|(_, attached)| attached.take()).expect("an attached name");
        placed.serving.close_writer().await.unwrap();
    }

    fn placed<T>(&self, name: &str, read: impl FnOnce(&Placed) -> T) -> T {
        read(self.names.lock().unwrap().0.get(name).and_then(|(_, attached)| attached.as_ref()).unwrap_or_else(|| panic!("{name} is not attached")))
    }

    pub fn uuid(&self, name: &str) -> Uuid { self.placed(name, |placed| placed.id) }

    pub fn database_id(&self, name: &str) -> [u8; 16] { *self.uuid(name).as_bytes() }

    pub fn serving(&self, name: &str) -> Arc<MultiServing> { self.placed(name, |placed| Arc::clone(&placed.serving)) }

    pub fn token_authority(&self, name: &str) -> TokenAuthority { self.serving(name).token_authority().expect("a Multi writer issues tokens") }

    /// The identity keys of `table` in `name` at its writer's head.
    pub async fn iids(&self, name: &str, table: &TableRef) -> TableIids {
        self.serving(name).database().lock().await.head().snapshot.iids(table)
    }

    /// Flushes `name`'s head into a published root, so later reads find its rows in published files.
    pub async fn flush(&self, name: &str) {
        self.serving(name).database().lock().await.retained_root(None).await.unwrap();
    }

    /// Runs every compaction `name`'s root offers, as its job loop would.
    pub async fn compact(&self, name: &str) {
        let (id, serving) = self.placed(name, |placed| (placed.id, Arc::clone(&placed.serving)));
        let mut database = serving.database().lock().await;
        self.cell.logs().compact_all(id, &mut database).await.unwrap();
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
            if let Some(placed) = attached { placed.serving.close_writer().await.unwrap(); }
        }
        self.node.shutdown(); tokio::time::timeout(Duration::from_secs(10), self.node_task).await.unwrap().unwrap().unwrap();
        (names, self.attachments.into_inner())
    }
}
