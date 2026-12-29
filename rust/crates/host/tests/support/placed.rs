//! A node whose databases are Multi writers placed on one in-memory test cell, and the hooks a test drives them with.

#![allow(dead_code)]

use rtdb_cell::seat::Seat;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, atomic::{AtomicBool, AtomicI64, Ordering}},
    time::Duration,
};

use async_trait::async_trait;
use rtdb_maintenance::jobs::{JobDispatcher, JobWorkers};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_domain::names::NodeId;
use rtdb_fold_persisted::HeadState;

use rtdb_catalog::TrieCatalog;
use rtdb_catalog::Decision;
use rtdb_maintenance::jobs::{JobReply, JobRequest};
use rtdb_session::node_runtime::{Database, Node, NodeOptions, NodeServices};
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_session::serving::Attachment;
use bijection_effects::{WallClock, WallTime};
#[path = "../fixtures/mod.rs"]
mod fixtures;

use fixtures::hosted_cell::{DEFAULT_MEMORY_BYTES, HostedCell};
use rtdb_tx::transact::{Cell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_tx_contract::{receipt::Receipt, valid_time::ValidTime};
use {rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}, rtdb_value::{error::{Anomaly, Kind, Result}, timestamp::Timestamp}};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[path = "backoff.rs"]
pub mod backoff;

pub const WRITER_RETRIES: u64 = 16;

/// The node that parks a database whose seat closed. No attachment opens a writer on it.
const PARKING_NODE: u8 = 245;

pub fn transient_writer_error(error: &Anomaly) -> bool {
    matches!(error.kind, Kind::Unavailable(_) | Kind::Interrupted(_) | Kind::Route(_))
        || error.code == rtdb_log::errors::LOG_CONFLICT
        || error.code == rtdb_writer::errors::ROOT_OVERTAKEN
        || error.code == rtdb_maintenance::errors::JOB_LATE
}

pub async fn writer_backoff(attempt: u64) {
    tokio::time::sleep(backoff::delay(10, attempt)).await;
}

/// A configured local `rtdb` principal with default read-write policy for node integration tests.
pub async fn principal() -> Arc<rtdb_auth::Principal> {
    fixtures::authz::placed_principal(fixtures::authz::PlacedRole::Writer).await
}

pub async fn eraser() -> Arc<rtdb_auth::Principal> {
    fixtures::authz::placed_principal(fixtures::authz::PlacedRole::Eraser).await
}

/// A clock that moves on a millisecond at every reading unless held, and by whole durations when a test moves it.
pub struct TestClock {
    micros: AtomicI64,
    held: AtomicBool,
}

impl TestClock {
    pub fn starting_at(micros: i64) -> Arc<Self> {
        Arc::new(Self { micros: AtomicI64::new(micros), held: AtomicBool::new(false) })
    }

    pub fn advance(&self, by: Duration) {
        self.micros.fetch_add(i64::try_from(by.as_micros()).unwrap(), Ordering::Relaxed);
    }

    /// Sets the clock to `micros`, backwards too, as a test stepping its clock does.
    pub fn set(&self, micros: i64) {
        self.micros.store(micros, Ordering::Relaxed);
    }

    /// Stops the clock moving on at each reading, or lets it move again.
    pub fn hold(&self, held: bool) {
        self.held.store(held, Ordering::Relaxed);
    }

    fn peek(&self) -> Timestamp {
        Timestamp(self.micros.load(Ordering::Relaxed))
    }
}

impl WallClock for TestClock {
    fn now(&self) -> WallTime {
        let step = if self.held.load(Ordering::Relaxed) { 0 } else { 1000 };
        WallTime::from_micros(self.micros.fetch_add(step, Ordering::Relaxed))
    }
}

/// A domain without workers: its jobs build in the writer's own process.
struct InProcess;

#[async_trait]
impl JobWorkers for InProcess {
    async fn workers(&self, _: &StorageDomain) -> Result<Vec<NodeId>> {
        Ok(Vec::new())
    }
    async fn request(&self, _: NodeId, _: &rtdb_maintenance::jobs::JobRequest, _: &mut rtdb_maintenance::jobs::Renewals<'_>, _: &tokio_util::sync::CancellationToken) -> Result<rtdb_maintenance::jobs::JobReply> {
        panic!("No remote job workers")
    }

}

struct Attached {
    db_id: Uuid,
    serving: Arc<Attachment>,
    seat: Arc<Seat>,
}

pub struct Placed {
    pub node: Node,
    pub cell: HostedCell,
    pub clock: Arc<TestClock>,
    driver: JoinHandle<Result<()>>,
    jobs: JobDispatcher,
    attached: Mutex<BTreeMap<String, Attached>>,
    /// The next head version a placement is installed at, so every attachment is a placement afresh.
    epochs: AtomicI64,
    /// The retry key of the next `transact`.
    keys: AtomicI64,
}

impl Placed {
    /// The node defaults.
    pub fn options() -> NodeOptions { NodeOptions::default() }

    /// Services over `clock`, which the cell's writers stamp their transactions with too.
    pub fn services(clock: Arc<TestClock>, local: NodeServices) -> NodeServices {
        NodeServices { clock, ..local }
    }

    /// A placed node with `rtdb` attached, under `local`'s identities, observers and catalog providers.
    pub async fn start(local: NodeServices) -> Self {
        let clock = TestClock::starting_at(1_000_000);
        Self::start_with(Self::options(), Self::services(clock.clone(), local), clock).await
    }

    /// A placed node opened with `options` and `services`, whose clock must be `clock`, with `rtdb` attached.
    pub async fn start_with(options: NodeOptions, services: NodeServices, clock: Arc<TestClock>) -> Self {
        Self::start_with_cell_memory(options, services, clock, DEFAULT_MEMORY_BYTES).await
    }

    pub async fn start_with_cell_memory(options: NodeOptions, services: NodeServices, clock: Arc<TestClock>, memory_bytes: usize) -> Self {
        let placed = Self::open(&options, services, clock, memory_bytes).await;
        placed.attach("rtdb").await;
        placed
    }

    /// A placed node with `rtdb` attached and a custom compaction / cold-tier `MergeConfig`.
    pub async fn start_with_merge_config(local: NodeServices, merge_config: rtdb_maintenance::MergeConfig) -> Self {
        let clock = TestClock::starting_at(1_000_000);
        let placed = Self::open_with_merge(&Self::options(), Self::services(clock.clone(), local), clock, DEFAULT_MEMORY_BYTES, Some(merge_config), None).await;
        placed.attach("rtdb").await;
        placed
    }

    /// A placed node on the virtual time of `effects`, with `rtdb` attached. Its clock starts with that of the keepers.
    pub async fn start_simulated(
        local: NodeServices,
        effects: &rtdb_effects::Effects,
        merge_config: Option<rtdb_maintenance::MergeConfig>,
    ) -> Self {
        let clock = TestClock::starting_at(3_600_000_000);
        static OPTIONS: OnceLock<NodeOptions> = OnceLock::new();
        let placed = Self::open_with_merge(
            OPTIONS.get_or_init(Self::options),
            Self::services(clock.clone(), local),
            clock,
            DEFAULT_MEMORY_BYTES,
            merge_config,
            Some(effects),
        )
        .await;
        placed.attach("rtdb").await;
        placed
    }

    /// A placed node with nothing attached.
    pub async fn empty(local: NodeServices) -> Self {
        let clock = TestClock::starting_at(1_000_000);
        Self::open(&Self::options(), Self::services(clock.clone(), local), clock, DEFAULT_MEMORY_BYTES).await
    }

    async fn open(options: &NodeOptions, services: NodeServices, clock: Arc<TestClock>, memory_bytes: usize) -> Self {
        Self::open_with_merge(options, services, clock, memory_bytes, None, None).await
    }

    async fn open_with_merge(
        options: &NodeOptions,
        services: NodeServices,
        clock: Arc<TestClock>,
        memory_bytes: usize,
        merge_config: Option<rtdb_maintenance::MergeConfig>,
        simulated_effects: Option<&rtdb_effects::Effects>,
    ) -> Self {
        let (node, driver) = rtdb_engine::node_assembly::open(options.clone(), services).await.unwrap();
        let clock_fn: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new({
            let clock = clock.clone();
            move || Timestamp(clock.now().as_micros())
        });
        let cell = match (simulated_effects, merge_config) {
            (Some(effects), config) => HostedCell::simulated(clock_fn, effects, memory_bytes, config),
            (None, Some(config)) => HostedCell::with_merge_config(clock_fn, memory_bytes, config),
            (None, None) => HostedCell::with_memory(clock_fn, memory_bytes),
        };
        let jobs = JobDispatcher::new(Arc::clone(cell.jobs()), Arc::new(InProcess));
        Self {
            node, cell, clock, jobs, driver: tokio::spawn(driver.run()),
            attached: Mutex::default(), epochs: AtomicI64::new(1), keys: AtomicI64::new(1),
        }
    }

    async fn open_writer_with_retry(&self, db_id: Uuid, writer_node: u8) -> rtdb_writer::WriterHandle {
        let mut retries = 0;
        loop {
            match self.cell.try_writer(db_id, writer_node).await {
                Ok(writer) => return writer,
                Err(error) if retries < WRITER_RETRIES && transient_writer_error(&error) => {
                    writer_backoff(retries).await;
                    retries += 1;
                }
                Err(error) => panic!("opening writer {writer_node} for {db_id} after {retries} retries: {error:?}"),
            }
        }
    }

    /// Attaches an already-created database (e.g. a fork child) under `name`.
    pub async fn attach_existing(&self, name: &str, db_id: Uuid) -> Arc<Database> {
        let epoch = self.epochs.fetch_add(1, Ordering::Relaxed);
        // Distinct node identities (1..=240, below `PARKING_NODE` and the nodes that `CellLogs` keeps for itself) keep simultaneous
        // attachments' ServedLogs from fencing each other while giving every restart a fresh failover node.
        let writer_node = u8::try_from((epoch - 1).rem_euclid(240) + 1).unwrap();
        let seat = Arc::new(Seat::new(self.open_writer_with_retry(db_id, writer_node).await));
        let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&self.cell.memory)).with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)));
        let permit = self.node.try_reserve_attachment_open().unwrap().expect("a placed open slot is free");
        let placement = AttachmentGeneration { database: db_id.into(), writer_epoch: u64::try_from(epoch).unwrap() };
        let database = self.node.attach_hosted(name.into(), Arc::clone(&serving), placement, permit).await.unwrap();
        self.attached.lock().unwrap().insert(name.into(), Attached { db_id, serving, seat });
        database
    }

    /// Detaches `name` and shuts its writer down, parks the database on a cold root, and wakes it from there.
    pub async fn park_and_wake(&self, name: &str) -> Arc<Database> {
        self.node.detach_local(name.into()).await.unwrap();
        self.seat(name).shutdown().await.unwrap();
        let id = self.database_id(name);
        let writer = self.open_writer_with_retry(id, PARKING_NODE).await;
        self.cell.park(id, &writer).await;
        drop(writer);
        self.attach(name).await
    }

    /// Runs compaction, artefacts, sections, and cold-manifest offloads until no further job applies.
    /// Returns `(total_applied, cold_offloads_applied)`.
    pub async fn compact_and_offload(&self, name: &str) -> (usize, usize) {
        let (seat, db_id) = (self.seat(name), self.database_id(name));
        let cancellation = CancellationToken::new();
        let mut total = 0usize;
        let mut offloads = 0usize;
        'plan: for _ in 0..128 {
            let Some(root) = seat.maintenance().job_root().await.unwrap() else { break };
            let root_id = (root.through, root.digest);
            let comp = self.cell.jobs().compaction_requests(db_id, root).await.unwrap();
            let requests = if !comp.is_empty() {
                comp
            } else {
                let mut reqs = self.cell.jobs().section_requests(db_id, root).await.unwrap().complete().unwrap();
                reqs.extend(self.cell.jobs().artefact_requests(db_id, root, &cancellation).await.unwrap());
                reqs.extend(self.cell.jobs().cold_offload_requests(db_id, root).await.unwrap());
                reqs
            };
            let mut applied = false;
            for request in requests {
                let is_offload = matches!(request.job, rtdb_maintenance::jobs::JobKind::ColdOffload { .. });
                if let Some(reply) = self.jobs.dispatch(request.clone()).await.unwrap() {
                    if matches!(reply, JobReply::Built(_) | JobReply::ColdOffloaded(_)) {
                        let accepted = match seat.maintenance().accept_job(request, reply).await {
                            Ok(decision) => decision,
                            Err(err) if matches!(err.code.name, "rtdb/root-overtaken" | "rtdb.maintenance/job-late") => None,
                            Err(err) => panic!("accept_job failed unexpectedly: {err:?}"),
                        };
                        if matches!(accepted, Some(Decision::Applied)) {
                            applied = true;
                            total += 1;
                            if is_offload {
                                offloads += 1;
                            }
                            if seat.maintenance().job_root().await.unwrap().map(|r| (r.through, r.digest)) != Some(root_id) {
                                continue 'plan;
                            }
                        } else if accepted.is_none() && applied {
                            continue 'plan;
                        }
                    }
                }
            }
            if !applied {
                break;
            }
        }
        (total, offloads)
    }

    /// Attaches `name`, creating it in the cell on its first attachment and failing its writer over on a later one.
    pub async fn attach(&self, name: &str) -> Arc<Database> {
        let existing = self.attached.lock().unwrap().get(name).map(|attached| attached.db_id);
        let db_id = match existing {
            Some(db_id) => db_id,
            None => {
                let db_id = Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes());
                self.cell.create(db_id).await;
                db_id
            }
        };
        self.attach_existing(name, db_id).await
    }

    /// Detaches `name`, shuts its writer down and attaches it again under a writer that fails over from it, which opens
    /// from what the cell holds durably: a restart of `name`.
    pub async fn restart(&self, name: &str) -> Arc<Database> {
        self.node.detach_local(name.into()).await.unwrap();
        self.seat(name).shutdown().await.unwrap();
        self.attach(name).await
    }

    /// Commits `effects` to `name` as one guarded write through its writer, under a retry key of its own: their
    /// declarations, then their rows.
    pub async fn transact(&self, name: &str, effects: impl IntoIterator<Item = impl Into<Effects>>) -> Receipt {
        let key = rtdb_domain::retry_identity::RetryIdentity::perpetual(
            self.keys.fetch_add(1, Ordering::Relaxed).wrapping_add(1).to_be_bytes().repeat(2),
        )
        .unwrap();
        let request = GuardedWrite {
            key, require: Vec::new(), window: Window::default(), guards: Vec::new(),
            then: effects.into_iter().map(Into::into).collect(),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, anchor: Default::default(),
        };
        if request.uses_erasure() { self.cell.pass_writes(); }
        self.serving(name).write().transact(request.into(), &CancellationToken::new()).await.unwrap()
    }

    /// Puts `documents`, each naming its `_id`, into `public.<table>` of `name`, valid from the transaction on.
    pub async fn put(&self, name: &str, table: &str, documents: Vec<StructFields<Value>>) -> Receipt {
        self.put_valid(name, table, documents, None).await
    }

    /// [`Self::put`], valid over `valid` when it is given.
    pub async fn put_valid(&self, name: &str, table: &str, documents: Vec<StructFields<Value>>, valid: Option<ValidTime>) -> Receipt {
        let rows = documents.into_iter().map(|document| row(document, valid)).collect();
        self.transact(name, vec![RowEffect::Put { table: TableRef::new("public", table), rows, if_absent: false }]).await
    }

    /// Deletes `ids` from `public.<table>` of `name`, from the transaction on or over `valid`.
    pub async fn delete(&self, name: &str, table: &str, ids: Vec<EntityId>, valid: Option<ValidTime>) -> Receipt {
        self.transact(name, vec![RowEffect::Delete { table: TableRef::new("public", table), ids, valid }]).await
    }

    /// The writer serving `name`.
    pub fn serving(&self, name: &str) -> Arc<Attachment> {
        Arc::clone(&self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).serving)
    }

    pub fn seat(&self, name: &str) -> Arc<Seat> {
        Arc::clone(&self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).seat)
    }

    pub fn database_id(&self, name: &str) -> Uuid {
        self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).db_id
    }

    /// Flushes every row of `name`'s head into a published root, which also names every definition since the last one.
    pub async fn flush(&self, name: &str) {
        self.seat(name).maintenance().retained_root(None).await.unwrap();
    }

    /// Builds, in this process, every compaction, artefact and section `name`'s newest root offers, pass after pass until a pass
    /// applies nothing.
    pub async fn compact_all(&self, name: &str) {
        let (seat, db_id) = (self.seat(name), self.database_id(name));
        let cancellation = CancellationToken::new();
        loop {
            let Some(root) = seat.maintenance().job_root().await.unwrap() else { return };
            let mut requests = self.cell.jobs().compaction_requests(db_id, root).await.unwrap();
            requests.extend(self.cell.jobs().artefact_requests(db_id, root, &cancellation).await.unwrap());
            requests.extend(self.cell.jobs().section_requests(db_id, root).await.unwrap().complete().unwrap());
            let mut applied = false;
            for request in requests {
                if let Some(reply @ JobReply::Built(_)) = self.jobs.dispatch(request.clone()).await.unwrap() {
                    let decision = match seat.maintenance().accept_job(request, reply).await {
                        Ok(decision) => decision,
                        Err(err) if matches!(err.code.name, "rtdb/root-overtaken" | "rtdb.maintenance/job-late") => None,
                        Err(err) => panic!("accept_job failed unexpectedly: {err:?}"),
                    };
                    applied |= decision == Some(Decision::Applied);
                }
            }
            if !applied {
                return;
            }
        }
    }

    /// Surface transient failures so the planner can retry with a current root and writer epoch.
    pub async fn apply_job(&self, name: &str, request: JobRequest) -> Result<Option<Decision>> {
        let Some(reply) = self.jobs.dispatch(request.clone()).await? else { return Ok(None) };
        self.seat(name).maintenance().accept_job(request, reply).await
    }

    /// `name`'s applied head, as its writer last folded it.
    pub async fn head(&self, name: &str) -> HeadState {
        self.seat(name).maintenance().applied_head().await.unwrap()
    }

    /// The applied head with the requested table's persisted catalog leaves available to inspect.
    pub async fn head_with_table(&self, name: &str, table: &TableRef) -> HeadState {
        self.head(name).await.make_resident(std::slice::from_ref(table)).await.unwrap()
    }

    pub async fn trie_catalog(&self, name: &str, table: &TableRef) -> Arc<TrieCatalog> {
        Arc::clone(self.head_with_table(name, table).await.snapshot().trie_catalog_ref())
    }

    pub async fn stop(self) {
        let writers: Vec<_> = self.attached.lock().unwrap().values().map(|attached| Arc::clone(&attached.seat)).collect();
        for seat in writers {
            seat.shutdown().await.unwrap();
        }
        self.node.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.driver).await.unwrap().unwrap().unwrap();
    }
}

/// A row of `document`, keyed by its `_id`.
pub fn row(mut document: StructFields<Value>, valid: Option<ValidTime>) -> Row {
    let id = match document.remove("_id").expect("a document names its _id") {
        Value::I64(id) => EntityId::Integer(id),
        Value::I32(id) => EntityId::Integer(i64::from(id)),
        Value::Utf8(id) => EntityId::String(id.to_string()),
        Value::Binary(id) => EntityId::Binary(id.to_vec()),
        other => panic!("unsupported _id {other:?}"),
    };
    let cells = document.into_iter().map(|(column, value)| (column, Cell::Value(value))).collect();
    Row { id, valid, cells }
}
