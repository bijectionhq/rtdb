//! A node whose databases are Multi writers placed on one in-memory test cell, and the hooks a test drives them with.

#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex, atomic::{AtomicI64, Ordering}},
    time::Duration,
};

use async_trait::async_trait;
use rtdb_db::{DomainId, JobDispatcher, WorkerDirectory};
use rtdb_identity::NodeId;
use rtdb_index::{HeadState, TrieCatalog, catalog::Decision};
use rtdb_log::{SignedTime, WitnessSource};
use rtdb_maintenance::jobs::JobReply;
use rtdb_node::{
    ApplicationPlacement, Clock, Database, Membership, MultiServing, NativeResources, Node, NodeOptions, NodeServices,
    SearchFileFormat, TestCell, default_artefact_kinds,
};
use rtdb_storage::MemoryStore;
use rtdb_types::{Result, Timestamp};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// A clock that moves on a millisecond at every reading, and by whole durations when a test moves it.
pub struct TestClock(AtomicI64);

impl TestClock {
    pub fn starting_at(micros: i64) -> Arc<Self> {
        Arc::new(Self(AtomicI64::new(micros)))
    }

    pub fn advance(&self, by: Duration) {
        self.0.fetch_add(i64::try_from(by.as_micros()).unwrap(), Ordering::Relaxed);
    }

    fn peek(&self) -> Timestamp {
        Timestamp(self.0.load(Ordering::Relaxed))
    }
}

impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.fetch_add(1000, Ordering::Relaxed))
    }
}

/// Signs the clock's current reading over every challenge.
struct ClockWitnesses(Arc<TestClock>);

#[async_trait]
impl WitnessSource for ClockWitnesses {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        let now = self.0.peek();
        Ok(SignedTime { challenge, lower: now, upper: now })
    }
}

/// A domain without workers: its jobs build in the writer's own process.
struct InProcess;

#[async_trait]
impl WorkerDirectory for InProcess {
    async fn workers(&self, _: &DomainId) -> Result<Vec<(NodeId, SocketAddr)>> {
        Ok(Vec::new())
    }
}

struct Attached {
    db_id: Uuid,
    serving: Arc<MultiServing>,
}

pub struct Placed {
    pub node: Node,
    pub cell: TestCell,
    pub clock: Arc<TestClock>,
    driver: JoinHandle<Result<()>>,
    jobs: JobDispatcher,
    attached: Mutex<BTreeMap<String, Attached>>,
    /// The next head version a placement is installed at, so every attachment is a placement afresh.
    epochs: AtomicI64,
}

impl Placed {
    /// The defaults the classic suites ran on, with membership placed.
    pub fn options() -> NodeOptions {
        let mut options = NodeOptions::default();
        options.membership = Membership::Placed;
        options.automatic_compaction = false;
        options.automatic_gc = false;
        options.automatic_artefacts = false;
        options
    }

    /// Services over `clock`, which the cell's writers stamp their transactions with too.
    pub fn services(clock: Arc<TestClock>, local: NodeServices) -> NodeServices {
        NodeServices {
            resources: Arc::new(NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret))),
            clock,
            ..local
        }
    }

    /// A placed node with `xtdb` attached, under `local`'s identities, observers and catalog providers.
    pub async fn start(local: NodeServices) -> Self {
        let clock = TestClock::starting_at(1_000_000);
        Self::start_with(Self::options(), Self::services(clock.clone(), local), clock).await
    }

    /// A placed node opened with `options` and `services`, whose clock must be `clock`, with `xtdb` attached.
    pub async fn start_with(mut options: NodeOptions, services: NodeServices, clock: Arc<TestClock>) -> Self {
        let placed = Self::open(&mut options, services, clock).await;
        placed.attach("xtdb").await;
        placed
    }

    /// A placed node with nothing attached.
    pub async fn empty(local: NodeServices) -> Self {
        let clock = TestClock::starting_at(1_000_000);
        Self::open(&mut Self::options(), Self::services(clock.clone(), local), clock).await
    }

    async fn open(options: &mut NodeOptions, services: NodeServices, clock: Arc<TestClock>) -> Self {
        options.membership = Membership::Placed;
        let (node, driver) = Node::open(options.clone(), services).await.unwrap();
        let cell = TestCell::building(
            Arc::new(MemoryStore::default()),
            Arc::new({
                let clock = clock.clone();
                move || clock.now()
            }),
            Arc::new(ClockWitnesses(clock.clone())),
            default_artefact_kinds(SearchFileFormat::default()),
        );
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        let jobs = JobDispatcher::new(cell.storage().clone(), Arc::new(InProcess), Arc::new(tls));
        Self {
            node, cell, clock, jobs, driver: tokio::spawn(driver.run()),
            attached: Mutex::default(), epochs: AtomicI64::new(1),
        }
    }

    /// Attaches `name`, creating it in the cell on its first attachment and failing its writer over on a later one.
    pub async fn attach(&self, name: &str) -> Arc<Database> {
        let existing = self.attached.lock().unwrap().get(name).map(|attached| attached.db_id);
        let db_id = match existing {
            Some(db_id) => db_id,
            None => {
                let db_id = Uuid::new_v4();
                self.cell.create(db_id).await;
                db_id
            }
        };
        let epoch = self.epochs.fetch_add(1, Ordering::Relaxed);
        let writer_node = if epoch % 2 == 1 { 1 } else { 2 };
        let serving = Arc::new(MultiServing::new(self.cell.writer(db_id, writer_node).await, Arc::clone(&self.cell.memory)));
        let permit = self.node.try_reserve_placed_open().unwrap().expect("a placed open slot is free");
        let placement = ApplicationPlacement { installation: db_id, directory_epoch: u64::try_from(epoch).unwrap(), segment: 0 };
        let database = self.node.attach_multi(name.into(), Arc::clone(&serving), placement, permit).await.unwrap();
        self.attached.lock().unwrap().insert(name.into(), Attached { db_id, serving });
        database
    }

    /// Detaches `name`, shuts its writer down and attaches it again under a writer that fails over from it, which opens
    /// from what the cell holds durably: a restart of `name`.
    pub async fn restart(&self, name: &str) -> Arc<Database> {
        self.node.detach_local(name.into()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.node.catalog().detached(name)).await.unwrap();
        self.serving(name).shutdown_writer().await.unwrap();
        self.attach(name).await
    }

    /// The writer serving `name`.
    pub fn serving(&self, name: &str) -> Arc<MultiServing> {
        Arc::clone(&self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).serving)
    }

    pub fn database_id(&self, name: &str) -> Uuid {
        self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).db_id
    }

    /// Flushes every row of `name`'s head into a published root, which also names every definition since the last one.
    pub async fn flush(&self, name: &str) {
        self.serving(name).database().lock().await.retained_root(None).await.unwrap();
    }

    /// Builds, in this process, every compaction and artefact `name`'s newest root offers, pass after pass until a pass
    /// applies nothing.
    pub async fn compact_all(&self, name: &str) {
        let (serving, db_id) = (self.serving(name), self.database_id(name));
        let cancellation = CancellationToken::new();
        loop {
            let mut database = serving.database().lock().await;
            let Some(root) = database.job_root() else { return };
            let mut requests = self.cell.storage().compaction_requests(db_id, root).await.unwrap();
            requests.extend(self.cell.storage().artefact_requests(db_id, root, &cancellation).await.unwrap());
            let mut applied = false;
            for request in requests {
                if let Some(reply @ JobReply::Built(_)) = self.jobs.dispatch(request.clone()).await.unwrap() {
                    applied |= database.accept_job(&request, reply).await.unwrap() == Some(Decision::Applied);
                }
            }
            if !applied {
                return;
            }
        }
    }

    /// `name`'s applied head, as its writer last folded it.
    pub async fn head(&self, name: &str) -> HeadState {
        self.serving(name).database().lock().await.head()
    }

    /// The tries of `name`'s applied head whose leaves are resident.
    pub async fn trie_catalog(&self, name: &str) -> Arc<TrieCatalog> {
        Arc::clone(self.head(name).await.snapshot.trie_catalog_ref())
    }

    pub async fn stop(self) {
        let writers: Vec<_> = self.attached.lock().unwrap().values().map(|attached| Arc::clone(&attached.serving)).collect();
        for serving in writers {
            serving.shutdown_writer().await.unwrap();
        }
        self.node.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.driver).await.unwrap().unwrap().unwrap();
    }
}
