//! An end-to-end default-mode harness: an in-memory source and replica log over a `MemoryStore`, driving one
//! partition through write, flush (`Publish`, `RootPublish`), drop and `open_from_root`, then reading it back.
//! Conformance includes this file by path, so it names only public API.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_format::{
    data::{StoredEvent, StoredOperation},
    envelope::SourceMessage,
    keys::CURRENT_STORAGE_VERSION,
    log::proto::resolved_tx::DbOp,
};
use rtdb_index::{head::HeadState, catalog::PageCache, fold_meta::FoldMetaLimits};
use rtdb_replication::{
    DatabaseEffects, NativeServingAuthority, NativeServingHandle, PartitionLogs, ProgressMonitor, RecoveredPartition,
    Replay, ReplicationConfig, ReplicationDriver, ReplicationHandle, Role, open_from_root,
};
use rtdb_storage::{
    MemoryStore, ObjectKey, ObjectStore, cache::BufferPool,
    log::{AppendBuffer, AppendMode, AppendReceipt, GuardedAppend, IntakeLog, Log, LogOffset, LogRange, LogRecord, LogTail, MemoryLog, SharedLog},
};
use rtdb_trie::TrieConfig;
use rtdb_tx::{ChallengeWitnesses, DecisionClock, InteractiveTransaction, ResolveContext, SourceTransaction, WitnessDecisionClock, SubmitOptions, TransactionAuthorization, TxOp};
use rtdb_types::{Iid, MemoryBudget, ReplicaPosition, Result, SourcePosition, StorageEpoch, StructFields, TableRef, Timestamp, TransactionKey, Value, kernel::Pos};
use tokio_util::sync::CancellationToken;

pub const INCARNATION: [u8; 16] = [7; 16];
const WAIT: Duration = Duration::from_secs(10);

struct AllowRoles;
impl TransactionAuthorization for AllowRoles {
    fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) }
}

/// Accepts every database operation; the fold, not the node, is what these tests observe.
pub struct NoEffects;
#[async_trait]
impl DatabaseEffects for NoEffects {
    fn check_db_op(&self, _: &DbOp) -> Result<()> { Ok(()) }
    async fn apply_db_op(&self, _: &DbOp) -> Result<()> { Ok(()) }
}

/// The durable state of one database, which outlives every driver opened over it.
pub struct Harness {
    pub store: Arc<MemoryStore>,
    pub source: Arc<dyn Log>,
    pub replica: Arc<MemoryLog>,
    pub memory: Arc<MemoryBudget>,
    pub cache_bytes: usize,
    /// The catalog page cache, a share of `memory`, kept across opens as a node keeps it.
    pub pages: Arc<PageCache>,
    pub config: ReplicationConfig,
    /// The driver's clock, which `tick` advances and `at` sets.
    clock: Arc<AtomicI64>,
    /// The replica log as the driver appends to it: `replica`, or `replica` taking timed originals.
    replica_log: Arc<dyn Log>,
    decision_clock: Option<Arc<dyn DecisionClock>>,
    /// The store the driver reads and writes through: `store`, or a store over it.
    objects: Option<Arc<dyn ObjectStore>>,
}

/// One driver over the harness's logs, leading its partition.
pub struct Running {
    pub handle: ReplicationHandle,
    pub serving: Option<NativeServingHandle>,
    pub partition: Arc<rtdb_index::PartitionState>,
    pub storage: Arc<BufferPool>,
    resolve: Arc<ResolveContext>,
    task: tokio::task::JoinHandle<Result<()>>,
}

impl Harness {
    pub fn new() -> Self { Self::with(ReplicationConfig::default(), 1 << 30, 1 << 26, 1 << 24) }

    /// A harness whose database draws on `memory_bytes`, of which `pages_bytes` are its catalog page cache, and
    /// caches `cache_bytes` of objects.
    pub fn with(config: ReplicationConfig, memory_bytes: usize, cache_bytes: usize, pages_bytes: usize) -> Self {
        let memory = MemoryBudget::new(memory_bytes);
        let replica = Arc::new(MemoryLog::new(1 << 26));
        Self {
            pages: PageCache::new(memory.scope_with_limit(pages_bytes)),
            store: Arc::new(MemoryStore::default()),
            source: Arc::new(MemoryLog::new(1 << 26)),
            memory,
            cache_bytes,
            config: ReplicationConfig {
                may_lead: true, idle_heartbeat: false, assertion_interval: Duration::from_millis(5),
                flush_max_age: Duration::from_secs(24 * 60 * 60), ..config
            },
            clock: Arc::new(AtomicI64::new(1_000)),
            replica_log: Arc::clone(&replica) as Arc<dyn Log>,
            replica,
            decision_clock: None,
            objects: None,
        }
    }

    /// Appends its replica records to a local log at `path`, whose positions are byte offsets, not record counts.
    pub fn local_replica(mut self, path: impl AsRef<std::path::Path>) -> Self {
        let (log, driver) = rtdb_storage::log::LocalLog::open(path,
            rtdb_storage::log::LocalLogOptions { maximum_message_bytes: 1 << 26, queue_capacity: 64 }).unwrap();
        tokio::spawn(driver.run(CancellationToken::new()));
        self.replica_log = log;
        self
    }

    /// The replica log the driver appends to and reads back.
    pub fn replica_log(&self) -> &Arc<dyn Log> { &self.replica_log }

    /// Takes interactive sources, which only a volatile intake log admits.
    pub fn interactive(mut self) -> Self {
        self.source = Arc::new(IntakeLog::for_local_replica(1 << 26, LogOffset(0)));
        self
    }

    /// Takes funded decisions, against a decision clock over `witnesses` for this incarnation.
    pub fn funded(mut self, time_witnesses: Arc<dyn ChallengeWitnesses>) -> Self {
        self.decision_clock = Some(Arc::new(WitnessDecisionClock::new(time_witnesses, INCARNATION)));
        self.replica_log = Arc::new(TimedOriginals(Arc::clone(&self.replica)));
        self
    }

    /// Reads and writes `store` through `objects`.
    pub fn over(mut self, objects: Arc<dyn ObjectStore>) -> Self {
        self.objects = Some(objects);
        self
    }

    fn objects(&self) -> Arc<dyn ObjectStore> {
        self.objects.clone().unwrap_or_else(|| Arc::clone(&self.store) as Arc<dyn ObjectStore>)
    }

    pub fn storage(&self) -> Arc<BufferPool> {
        Arc::new(BufferPool::new(self.objects(), self.cache_bytes))
    }

    pub fn logs(&self) -> Arc<PartitionLogs> {
        PartitionLogs::new(Arc::clone(&self.source), Arc::clone(&self.replica_log), StorageEpoch(0), StorageEpoch(0),
            CURRENT_STORAGE_VERSION, StorageEpoch(0), self.objects(), self.storage(),
            Arc::clone(&self.memory)).unwrap()
    }

    /// Opens the partition from its newest published root, as a restarting node does.
    pub async fn open(&self) -> Result<RecoveredPartition> {
        open_from_root(&self.logs(), INCARNATION, Arc::clone(&self.pages), TrieConfig::default(), FoldMetaLimits::default(),
            rtdb_types::LineageKeys::for_tests(), Replay::All, &CancellationToken::new()).await
    }

    pub async fn start(&self) -> Running { self.start_with(false).await }

    /// Starts a driver, with native serving attached when `serving`, and waits until it leads.
    pub async fn start_with(&self, serving: bool) -> Running {
        let running = self.run(Replay::All, self.config.clone(), serving).await;
        let mut status = running.handle.watch_status();
        let reached = tokio::time::timeout(WAIT, status.wait_for(|status| {
            matches!(status.role, Role::Leading(_) | Role::Stopped)
        })).await.expect("the driver leads");
        assert!(
            reached.is_ok_and(|status| matches!(status.role, Role::Leading(_))),
            "the driver stopped before leading at {:?}: {:?}",
            running.handle.status().replica_position,
            running.handle.progress().fault(),
        );
        running
    }

    /// Starts a driver that never leads and folds no record past `through`, as a node opens a quarantined database,
    /// and waits until it has folded everything up to there.
    pub async fn follow_through(&self, through: Pos) -> Running {
        let running = self.run(Replay::Through(through), ReplicationConfig { may_lead: false, ..self.config.clone() }, false).await;
        let mut status = running.handle.watch_status();
        let replica = ReplicaPosition::from_epoch_offset(StorageEpoch(0), i64::try_from(through.0).unwrap() - 1).unwrap();
        tokio::time::timeout(WAIT, async {
            while !{
                let current = status.borrow_and_update();
                current.replay_held || current.installed.is_some_and(|installed| installed.replica >= replica)
            } {
                status.changed().await.unwrap();
            }
        }).await.expect("the driver folds through its bound");
        running
    }

    async fn run(&self, replay: Replay, config: ReplicationConfig, serving: bool) -> Running {
        let logs = self.logs();
        let recovered = open_from_root(&logs, INCARNATION, Arc::clone(&self.pages), TrieConfig::default(),
            FoldMetaLimits::default(), rtdb_types::LineageKeys::for_tests(), replay, &CancellationToken::new()).await.unwrap();
        let storage = self.storage();
        let partition = Arc::clone(&recovered.partition);
        let progress = ProgressMonitor::new(recovered.progress.clone());
        let resolve = Arc::new(ResolveContext {
            footprint_grants: Default::default(), decision_clock: self.decision_clock.clone(), write_event_origins: false, owned_witness_scope: None,
            world_constraints: None, database: "xtdb".into(), storage: Arc::clone(&storage), memory: Arc::clone(&self.memory),
            query_options: Default::default(), scan_accelerators: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(AllowRoles), execution_observer: None, tracer: None,
        });
        let clock = Arc::clone(&self.clock);
        let (handle, mut driver) = ReplicationDriver::new_with_clock(config, logs, recovered, progress, Arc::clone(&resolve),
            Arc::new(NoEffects), CancellationToken::new(), Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))).unwrap();
        let serving = if serving {
            let authority = NativeServingAuthority { incarnation: INCARNATION, checkpoints: None };
            Some(driver.attach_native_serving(handle.clone(), authority).await.unwrap())
        } else { None };
        let task = tokio::spawn(driver.run());
        Running { handle, serving, partition, storage, resolve, task }
    }

    /// Waits until the replica log takes no record for several assertion intervals, so that a test comparing its
    /// head sees only what the test itself caused.
    pub async fn quiesce(&self) {
        let interval = self.config.assertion_interval * 5;
        tokio::time::timeout(WAIT, async {
            let mut last = Log::latest(self.replica.as_ref()).unwrap();
            loop {
                tokio::time::sleep(interval).await;
                let now = Log::latest(self.replica.as_ref()).unwrap();
                if now == last { break; }
                last = now;
            }
        }).await.expect("the replica log goes quiet");
    }

    pub fn tick(&self) -> Timestamp {
        Timestamp(self.clock.fetch_add(1_000, Ordering::SeqCst))
    }

    /// Sets the driver's clock to `micros`.
    pub fn at(&self, micros: i64) { self.clock.store(micros, Ordering::SeqCst); }

    /// The replica log's records, oldest first.
    pub async fn replica_records(&self) -> Vec<LogRecord> {
        let latest = Log::latest(self.replica.as_ref()).unwrap().0;
        if latest < 0 { return Vec::new(); }
        self.replica.read_range(LogOffset(0), LogOffset(latest + 1)).await.unwrap()
    }

    pub async fn object_keys(&self) -> std::collections::BTreeSet<ObjectKey> {
        self.store.list(None).await.unwrap().into_iter().map(|object| object.key).collect()
    }

    /// Replaces every object not in `kept` with bytes that do not match its digest, as a torn or foreign write would.
    pub async fn corrupt_objects_except(&self, kept: &std::collections::BTreeSet<ObjectKey>) {
        for key in self.object_keys().await.difference(kept) {
            self.store.delete(key).await.unwrap();
            self.store.put(key, Bytes::from_static(b"not the published object")).await.unwrap();
        }
    }
}

impl Running {
    /// Submits `sql` as one transaction and waits until it is read back; returns its key.
    pub async fn write(&self, harness: &Harness, sql: &str) -> Result<TransactionKey> {
        let transaction = SourceTransaction::new(vec![TxOp::Sql { sql: sql.into(), args: None }], SubmitOptions::default(), &harness.memory)?;
        let position = self.handle.submit_source_encoded(transaction.encode()?.into_bytes(), harness.tick()).await?;
        self.applied(position).await
    }

    /// Stages SQL against the installed snapshot and submits it once the writer's receipt clock is ready.
    pub async fn write_interactive(&self, harness: &Harness, sql: &str) -> Result<TransactionKey> {
        let mut status = self.handle.watch_status();
        tokio::time::timeout(WAIT, async {
            while !status.borrow_and_update().interactive_ready { status.changed().await.unwrap(); }
        }).await.expect("the writer takes interactive sources");
        let mut transaction = InteractiveTransaction::open(
            self.partition.snapshot(),
            harness.tick(),
            SubmitOptions::default(),
            Arc::clone(&self.resolve),
        )?;
        transaction.apply(TxOp::Sql { sql: sql.into(), args: None }.into()).await?;
        let position = self.handle.submit_source_interactive(transaction.into_source()?, harness.tick()).await?;
        self.applied(position).await
    }

    /// Submits `message` and waits until it is read back.
    pub async fn submit(&self, harness: &Harness, message: &SourceMessage) -> Result<TransactionKey> {
        let position = self.handle.submit_source(message, harness.tick()).await?;
        self.applied(position).await
    }

    async fn applied(&self, position: SourcePosition) -> Result<TransactionKey> {
        tokio::time::timeout(WAIT, self.handle.await_source(position, &CancellationToken::new())).await.expect("read back")?;
        Ok(self.handle.progress().current().tx_key.expect("an applied transaction"))
    }

    /// Cuts every live transaction into files and waits until a root published through `through` is read back.
    pub async fn flush(&self, harness: &Harness, through: TransactionKey) {
        harness.tick();
        let requested = self.handle.flush().await.unwrap();
        let mut status = self.handle.watch_status();
        let through = u64::try_from(through.tx_id.0).unwrap();
        let root_published = |status: &rtdb_replication::DriverStatus| {
            status.root_published.as_ref().is_some_and(|root_published| root_published.root_publish.through.0 >= through)
        };
        let reached = tokio::time::timeout(WAIT, status.wait_for(|status| {
            status.role == Role::Stopped || root_published(status)
        })).await.unwrap_or_else(|_| {
            panic!(
                "cut {through} remained unpublished after flush request {requested:?}; applied source {:?}, driver {:?}",
                self.handle.progress().current().source_position,
                self.handle.status(),
            )
        }).unwrap();
        assert!(root_published(&reached), "the driver stopped before publishing the cut: {:?}", self.handle.progress().fault());
    }

    /// The partition's head as the driver last installed it, live rows included.
    pub fn head(&self) -> HeadState { self.partition.value().head().unwrap() }

    /// Stops the driver, as a node drops a database.
    pub async fn stop(self) {
        self.handle.shutdown();
        tokio::time::timeout(WAIT, self.task).await.expect("the driver stops").unwrap().unwrap();
    }
}

/// The current version of every entity of `table` visible in `head`, by IID, from its files and then its live rows.
/// `_id` is left out, since each route writes it in its own representation; the IID is what identifies the entity.
pub async fn documents(head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef)
    -> BTreeMap<Iid, StructFields<Value>>
{
    let head = head.make_resident(std::slice::from_ref(table)).await.unwrap();
    let mut latest = BTreeMap::<Iid, StoredEvent>::new();
    // Visited oldest first, so an event that ties the current one on both keys replaces it.
    let mut offer = |event: StoredEvent| {
        let order = |event: &StoredEvent| (event.system_from, event.position.map(|position| (position.transaction.0, position.ordinal)));
        if latest.get(&event.iid).is_none_or(|current| order(&event) >= order(current)) { latest.insert(event.iid, event); }
    };
    if let Some(entry) = head.snapshot.table_entry(table) {
        let cancellation = CancellationToken::new();
        let mut tries = head.snapshot.trie_entries(table);
        tries.sort_by_key(|trie| trie.key.through());
        for trie in tries {
            rtdb_query::visit_full_trie_events(storage, memory, &cancellation, &entry.slug, trie, |events| {
                for row in 0..events.len() { offer(events.read_event(row)?); }
                Ok(())
            }).await.unwrap();
        }
    }
    for segment in head.snapshot.iter_segments(table) {
        for row in segment.ordered_events().unwrap() { offer(row.source.event().unwrap()); }
    }
    latest.into_iter().filter_map(|(iid, event)| match event.operation {
        StoredOperation::Put(cells) => Some((iid, cells.into_iter().filter(|(name, _)| name != "_id").collect())),
        _ => None,
    }).collect()
}

pub fn docs() -> TableRef { TableRef::new("public", "docs") }

/// A memory replica log that takes guarded timed originals, as a keeper log does.
struct TimedOriginals(Arc<MemoryLog>);
#[async_trait]
impl Log for TimedOriginals {
    fn shared(&self) -> Option<&dyn SharedLog> { self.0.shared() }
    fn maximum_append_bytes(&self) -> Option<usize> { self.0.maximum_append_bytes() }
    fn maximum_guarded_append_bytes(&self) -> Option<usize> { self.0.maximum_guarded_append_bytes() }
    fn maximum_timed_original_append_bytes(&self) -> Option<usize> { Some(1 << 20) }
    async fn enqueue(&self, payload: Bytes, timestamp: Timestamp) -> rtdb_storage::Result<AppendReceipt> { self.0.enqueue(payload, timestamp).await }
    async fn enqueue_guarded(&self, payload: Bytes, guard: GuardedAppend<'_>) -> rtdb_storage::Result<AppendReceipt> {
        self.0.enqueue_guarded(payload, guard).await
    }
    async fn enqueue_buffer(&self, buffer: &mut AppendBuffer, mode: AppendMode<'_>) -> rtdb_storage::Result<AppendReceipt> {
        self.0.enqueue_buffer(buffer, mode).await
    }
    fn latest(&self) -> rtdb_storage::Result<LogOffset> { Log::latest(self.0.as_ref()) }
    async fn retained_floor(&self) -> rtdb_storage::Result<Option<LogOffset>> { self.0.retained_floor().await }
    async fn trim_before(&self, boundary: LogOffset) -> rtdb_storage::Result<()> { self.0.trim_before(boundary).await }
    async fn recovery_tail(&self, after: LogOffset) -> rtdb_storage::Result<Option<Box<dyn LogTail>>> { self.0.recovery_tail(after).await }
    async fn tail(&self, after: LogOffset) -> rtdb_storage::Result<Box<dyn LogTail>> { self.0.tail(after).await }
    async fn range(&self, from: LogOffset, to: LogOffset) -> rtdb_storage::Result<Box<dyn LogRange>> { self.0.range(from, to).await }
    async fn read_range(&self, from: LogOffset, to: LogOffset) -> rtdb_storage::Result<Vec<LogRecord>> { self.0.read_range(from, to).await }
}
