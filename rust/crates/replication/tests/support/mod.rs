//! An end-to-end default-mode harness: an in-memory source and replica log over a `MemoryStore`, driving one
//! partition through write, flush (`Publish`, `Announce`), drop and `open_from_root`, then reading it back.
//! Conformance includes this file by path, so it names only public API.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_format::{
    data::{StoredEvent, StoredOperation},
    envelope::{SourceBody, SourceMessage},
    keys::CURRENT_STORAGE_VERSION,
    log::proto::{self, resolved_tx::DbOp},
};
use rtdb_index::{head::HeadState, catalog::PageCache, fold_meta::FoldMetaLimits};
use rtdb_replication::{
    DatabaseEffects, NativeServingAuthority, NativeServingHandle, PartitionLogs, ProgressMonitor, RecoveredPartition,
    ReplicationConfig, ReplicationDriver, ReplicationHandle, Role, open_from_root,
};
use rtdb_storage::{MemoryStore, ObjectKey, ObjectStore, cache::BufferPool, log::{IntakeLog, Log, LogOffset, MemoryLog}};
use rtdb_trie::TrieConfig;
use rtdb_tx::{ResolveContext, SourceTransaction, SubmitOptions, TransactionAuthorization, TxOp};
use rtdb_types::{Iid, MemoryBudget, Result, SourcePosition, StorageEpoch, StructFields, TableRef, Timestamp, TransactionKey, Value};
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
    pub config: ReplicationConfig,
    clock: std::sync::atomic::AtomicI64,
}

/// One driver over the harness's logs, leading its partition.
pub struct Running {
    pub handle: ReplicationHandle,
    pub serving: Option<NativeServingHandle>,
    pub partition: Arc<rtdb_index::PartitionState>,
    pub storage: Arc<BufferPool>,
    task: tokio::task::JoinHandle<Result<()>>,
}

impl Harness {
    pub fn new() -> Self { Self::with(ReplicationConfig::default(), 1 << 30, 1 << 26) }

    /// A harness whose database draws on `memory_bytes` and caches `cache_bytes` of objects.
    pub fn with(config: ReplicationConfig, memory_bytes: usize, cache_bytes: usize) -> Self {
        Self {
            store: Arc::new(MemoryStore::default()),
            source: Arc::new(MemoryLog::new(1 << 26)),
            replica: Arc::new(MemoryLog::new(1 << 26)),
            memory: MemoryBudget::new(memory_bytes),
            cache_bytes,
            config: ReplicationConfig {
                may_lead: true, idle_heartbeat: false, assertion_interval: Duration::from_millis(5),
                flush_max_age: Duration::from_secs(24 * 60 * 60), ..config
            },
            clock: std::sync::atomic::AtomicI64::new(1_000),
        }
    }

    /// Takes interactive sources, which only a volatile intake log admits.
    pub fn interactive(mut self) -> Self {
        self.source = Arc::new(IntakeLog::new(1 << 26, LogOffset(0)));
        self
    }

    pub fn storage(&self) -> Arc<BufferPool> {
        Arc::new(BufferPool::new(Arc::clone(&self.store) as Arc<dyn ObjectStore>, self.cache_bytes))
    }

    pub fn logs(&self) -> Arc<PartitionLogs> {
        PartitionLogs::new(Arc::clone(&self.source), Arc::clone(&self.replica) as Arc<dyn Log>, StorageEpoch(0), StorageEpoch(0),
            CURRENT_STORAGE_VERSION, StorageEpoch(0), Arc::clone(&self.store) as Arc<dyn ObjectStore>, self.storage(),
            Arc::clone(&self.memory)).unwrap()
    }

    /// Opens the partition from its newest announced root, as a restarting node does.
    pub async fn open(&self) -> Result<RecoveredPartition> {
        open_from_root(&self.logs(), INCARNATION, PageCache::new(1 << 24), TrieConfig::default(), FoldMetaLimits::default(),
            &CancellationToken::new()).await
    }

    pub async fn start(&self) -> Running { self.start_with(false).await }

    /// Starts a driver, with native serving attached when `serving`, and waits until it leads.
    pub async fn start_with(&self, serving: bool) -> Running {
        let logs = self.logs();
        let recovered = open_from_root(&logs, INCARNATION, PageCache::new(1 << 24), TrieConfig::default(),
            FoldMetaLimits::default(), &CancellationToken::new()).await.unwrap();
        let storage = self.storage();
        let partition = Arc::clone(&recovered.partition);
        let progress = ProgressMonitor::new(recovered.progress.clone());
        let resolve = Arc::new(ResolveContext {
            footprint_grants: Default::default(), decision_clock: None, write_event_origins: false, owned_witness_scope: None,
            world_constraints: None, database: "xtdb".into(), storage: Arc::clone(&storage), memory: Arc::clone(&self.memory),
            query_options: Default::default(), scan_accelerators: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(AllowRoles), execution_observer: None, tracer: None,
        });
        let (handle, mut driver) = ReplicationDriver::new(self.config.clone(), logs, recovered, progress, resolve,
            Arc::new(NoEffects), CancellationToken::new()).unwrap();
        let serving = if serving {
            let authority = NativeServingAuthority { incarnation: INCARNATION, checkpoints: None };
            Some(driver.attach_native_serving(handle.clone(), authority).await.unwrap())
        } else { None };
        let task = tokio::spawn(driver.run());
        let mut status = handle.watch_status();
        tokio::time::timeout(WAIT, async {
            while !matches!(status.borrow_and_update().role, Role::Leading(_)) { status.changed().await.unwrap(); }
        }).await.expect("the driver leads");
        Running { handle, serving, partition, storage, task }
    }

    pub fn tick(&self) -> Timestamp {
        Timestamp(self.clock.fetch_add(1_000, std::sync::atomic::Ordering::SeqCst))
    }

    /// The replica log's records, oldest first.
    pub async fn replica_records(&self) -> Vec<rtdb_storage::log::LogRecord> {
        let latest = self.replica.latest().unwrap().0;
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

    /// Submits `transaction` through the interactive intake once the writer's receipt clock is ready, and waits
    /// until it is read back.
    pub async fn write_interactive(&self, harness: &Harness, sql: &str) -> Result<TransactionKey> {
        let mut status = self.handle.watch_status();
        tokio::time::timeout(WAIT, async {
            while !status.borrow_and_update().interactive_ready { status.changed().await.unwrap(); }
        }).await.expect("the writer takes interactive sources");
        let transaction = SourceTransaction::new(vec![TxOp::Sql { sql: sql.into(), args: None }], SubmitOptions::default(), &harness.memory)?;
        let position = self.handle.submit_source_interactive(transaction, harness.tick()).await?;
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

    /// Cuts every live transaction into files and waits until a root announced through `through` is read back.
    pub async fn flush(&self, harness: &Harness, through: TransactionKey) {
        let flush = SourceMessage::Protobuf(SourceBody::FlushBlock(proto::FlushBlock::default()));
        self.handle.submit_source(&flush, harness.tick()).await.unwrap();
        let mut status = self.handle.watch_status();
        let through = u64::try_from(through.tx_id.0).unwrap();
        tokio::time::timeout(WAIT, async {
            while !status.borrow_and_update().announced.as_ref().is_some_and(|announced| announced.announce.through.0 >= through) {
                status.changed().await.unwrap();
            }
        }).await.expect("the cut is announced and read back");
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
