//! One cell's head register over one storage domain, for tests (`test-util`).
//!
//! Databases are born `Cold`, a writer is woken or failed over by a seal of its own key, and a reader opens from the
//! root the head names, or from the newest root object and the segments above it while the database is awake.

use std::sync::Arc;

use rtdb_storage::ObjectStore;
use rtdb_log::db_log::Epoch;
use rtdb_logkeeper::{
    Lsn,
    log::{
        CellId, DbId, Feed, Head, Log, Next, PoolId, Record, RootBasis, Versioned, WriterKey, db_ref,
        memory::{MemoryLog, MemoryLogHandle},
    },
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use crate::multi::{
    FreshProbe, MultiDatabase, Won, no_writer,
    fork::adopt_child,
    roots::{self, ColdImage, ColdRoot, ForkCut, ForkRoot},
    seat::{checked_head, log_anomaly},
};
use rtdb_log::db_log::Seat;

use crate::{DomainStorage, replay::Committed};

/// The node that only reads the register: it seals nothing, so its key is never a segment's writer.
const OBSERVER: u8 = 0;

/// The node [`LogCell::end`] parks an awake database through.
const ENDING_NODE: u8 = 250;

/// Passive: one cell's head register and the storage domain its databases live in, as the cell's nodes act on them.
/// Node `n` writes under the key `[n; 32]`.
#[derive(Clone)]
pub struct LogCell {
    log: MemoryLog,
    storage: DomainStorage,
    store: Arc<dyn ObjectStore>,
}

impl LogCell {
    /// `store` is the store `storage` was opened over, which holds every database's root objects. The register fetches
    /// the roots its checkpoints name from `storage`'s root objects, as a node's log does.
    pub fn new(storage: DomainStorage, store: Arc<dyn ObjectStore>) -> Self {
        let log = MemoryLog::default();
        log.as_writer(Self::key(OBSERVER)).set_root_fetch(storage.parent_roots());
        Self { log, storage, store }
    }

    /// The same log, whose databases open from here on under `storage`, a reconfiguration of this cell's own.
    pub fn with_storage(&self, storage: DomainStorage) -> Self {
        Self { log: self.log.clone(), storage, store: Arc::clone(&self.store) }
    }

    /// The register itself, for its fault hooks (`accept_on_minority`, `silence`, `lose_member`, `lose_quorum`), its
    /// keepers' clock (`set_time`) and the cell's limits it names (`set_limits`).
    pub fn log(&self) -> &MemoryLog {
        &self.log
    }

    pub fn storage(&self) -> &DomainStorage {
        &self.storage
    }

    pub fn key(node: u8) -> WriterKey {
        WriterKey([node; 32])
    }

    /// The register as node `node` calls it.
    pub fn handle(&self, node: u8) -> MemoryLogHandle {
        self.log.as_writer(Self::key(node))
    }

    pub async fn head(&self, db_id: Uuid) -> Result<Versioned> {
        self.handle(OBSERVER).head(DbId(db_id)).await.map_err(log_anomaly)
    }

    /// Creates `db_id`'s head, born `Cold` on the empty root with the default window.
    pub async fn create(&self, db_id: Uuid) -> Result<Versioned> {
        self.create_windowed(db_id, rtdb_index::fold_meta::DEFAULT_HISTORY_WINDOW).await
    }

    /// Creates `db_id`'s head, born `Cold` on the empty root keeping `window`, as its creator does: its root object
    /// first, then its head.
    pub async fn create_windowed(&self, db_id: Uuid, window: std::time::Duration) -> Result<Versioned> {
        self.bear(db_id, &ColdImage::empty(window)?).await
    }

    /// Creates `child` parked on its empty birth root `cold`, as its creator does: its root object first, then its head.
    pub async fn bear(&self, child: Uuid, cold: &ColdImage) -> Result<Versioned> {
        roots::put_birth_root(self.store.as_ref(), child, cold).await?;
        self.handle(OBSERVER).create(DbId(child), cold.root.clone()).await.map_err(log_anomaly)
    }

    /// Creates `child` parked on `parent`'s root published through `at` with top-page digest `root`, read as `cut`, one
    /// fork deeper than `parent`, keeping `window` from its first cut: its root object first, then its head, adopted on
    /// `RootBasis::Fork` over the checkpoint `parent`'s root object at `at` carries, capped there.
    pub async fn bear_fork(&self, child: Uuid, parent: Uuid, at: u64, root: rtdb_lineage::Digest, cut: ForkCut, window: std::time::Duration) -> Result<ColdImage> {
        let inherited = roots::object_at(self.store.as_ref(), parent, Lsn(at)).await?;
        let RootBasis::Checkpoint(checkpoint) = inherited.basis.clone() else {
            return Err(Anomaly::incorrect("rtdb.log-cell/fork-at", "A fork inherits a root its flush checkpointed"));
        };
        let depth = inherited.depth()? + 1;
        let basis = RootBasis::Fork { cap: checkpoint.through, parent: checkpoint };
        let fork = ForkRoot { parent, at, root, cut, depth, window: roots::birth_window(window)? };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), basis.clone())?;
        roots::put_birth_root(self.store.as_ref(), child, &cold).await?;
        adopt_child(&self.handle(OBSERVER), DbId(child), cold.root.clone(), basis).await.map_err(log_anomaly)?;
        Ok(cold)
    }

    /// Ends `db_id`'s log as a drop does, parking it first through a writer of node `ENDING_NODE` while it is awake, and
    /// answers the witness its disposal takes; once ended, the witness of that end.
    pub async fn end(&self, db_id: Uuid) -> Result<crate::LogEnded> {
        let mut current = self.head(db_id).await?;
        if let Head::Hot { .. } = current.head {
            let mut writer = self.writer(db_id, ENDING_NODE).await?;
            writer.park().await?;
            current = self.head(db_id).await?;
        }
        if let Head::Cold { .. } = current.head {
            let end = Next::End { root: None, successor: None, lost: false, evidence: None, durable: None };
            current = self.handle(OBSERVER).seal(DbId(db_id), current.version, end).await.map_err(log_anomaly)?;
        }
        crate::LogEnded::checked(db_id, &current.head)
    }

    /// Builds in this process every compaction `writer`'s root of `db_id` offers, and has `writer` accept each one, as a
    /// writer's job loop does with no workers to dispatch to.
    pub async fn compact_all(&self, db_id: Uuid, writer: &mut MultiDatabase) -> Result<()> {
        use rtdb_maintenance::jobs::{JobBuilder, JobReply};
        let Some(root) = writer.job_root() else { return Ok(()) };
        let worker = crate::domain::DomainJobs(&self.storage);
        let cancellation = tokio_util::sync::CancellationToken::new();
        for request in self.storage.compaction_requests(db_id, root).await? {
            if let Some(built) = worker.build(&request, &cancellation).await? {
                writer.accept_job(&request, JobReply::Built(built)).await?;
            }
        }
        Ok(())
    }

    /// Where `db` lives in this cell, as Logkeeper names it.
    pub fn parent_ref(&self, db: Uuid) -> rtdb_logkeeper::log::DbRef {
        db_ref(CellId::new("cell").expect("a valid cell name"), PoolId::new("pool").expect("a valid pool name"), DbId(db))
    }

    /// What `db_id`'s history has committed: its segment's committed end while it is awake, what its head records
    /// otherwise.
    pub async fn committed(&self, db_id: Uuid) -> Result<Lsn> {
        let head = self.head(db_id).await?;
        match head.head.segment() {
            Some(segment) => Ok(self.handle(OBSERVER).query(&segment).await.map_err(log_anomaly)?.commit),
            None => Ok(head.head.recorded()),
        }
    }

    /// Node `node`'s writer of `db_id`. A parked database wakes from its root. An awake one is failed over: the keepers
    /// stop hearing from the writer its head names, node `node` seals over that writer's segment and opens from what
    /// the genesis walk finds. Node `node` sealing over its own segment is a restart on the same node.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> Result<MultiDatabase> {
        self.writer_on(db_id, node, Arc::new(self.handle(node))).await
    }

    /// [`Self::writer`], with node `node` calling the register through `log`: its own handle, or one that wraps it.
    pub async fn writer_on(&self, db_id: Uuid, node: u8, log: Arc<dyn Log>) -> Result<MultiDatabase> {
        let db = DbId(db_id);
        let key = Self::key(node);
        let current = log.head(db).await.map_err(log_anomaly)?;
        checked_head(log.as_ref(), db, &current.head)?;
        let won = match current.head.clone() {
            Head::Cold { .. } => {
                let sealed = log.seal(db, current.version, Next::Hot { writer: key, checkpoint: None }).await.map_err(log_anomaly)?;
                let segment = sealed.head.segment().ok_or_else(no_writer)?;
                let root = ColdImage::of_cold_head(&current.head).ok_or_else(no_writer)?;
                Won { log, db, version: sealed.version, segment, root, tail: Vec::new() }
            }
            Head::Hot { writer, segment, .. } => {
                if writer != key {
                    self.log.silence(writer);
                }
                let checkpoint = roots::newest_checkpoint_in(self.store.as_ref(), db_id, segment).await?;
                let sealed = log.seal(db, current.version, Next::Hot { writer: key, checkpoint }).await.map_err(log_anomaly)?;
                Won::failover(log, self.store.as_ref(), db, sealed).await?
            }
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        let mut database = self.storage.writer_database(db_id).await?;
        database.open_writer(won).await?;
        Ok(database)
    }

    /// The committed record at `at`, from the change feed of `db_id`; `None` past the committed end.
    pub async fn record(&self, db_id: Uuid, at: Lsn) -> Result<Option<Record>> {
        match self.handle(OBSERVER).feed(DbId(db_id), at, 1).await.map_err(log_anomaly)? {
            Feed::Records { records, .. } => Ok(records.into_iter().find(|(position, _)| *position == at).map(|(_, record)| record)),
            Feed::History { .. } => {
                Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.log-cell/below-root", "The position lies under a root"))
            }
        }
    }

    /// A reader of `db_id` that never appends. It opens from the root a `Cold` head names; while the database is awake,
    /// from the newest root object and every committed record of the segments above it. Its fresh reads ask the
    /// register.
    pub async fn reader(&self, db_id: Uuid) -> Result<MultiDatabase> {
        self.reader_opening(db_id, None).await
    }

    /// A reader of `db_id` like [`LogCell::reader`] that opens from `root` rather than the root its head names, and
    /// folds every committed record above it: what a replica opening from an older retained root does.
    pub async fn reader_from(&self, db_id: Uuid, root: ColdRoot) -> Result<MultiDatabase> {
        self.reader_opening(db_id, Some(root)).await
    }

    async fn reader_opening(&self, db_id: Uuid, opening: Option<ColdRoot>) -> Result<MultiDatabase> {
        let db = DbId(db_id);
        let log: Arc<dyn Log> = Arc::new(self.handle(OBSERVER));
        let head = log.head(db).await.map_err(log_anomaly)?;
        checked_head(log.as_ref(), db, &head.head)?;
        let mut database = self.storage.reader_database(db_id).await?;
        let root = match head.head.clone() {
            cold @ Head::Cold { .. } => ColdImage::of_cold_head(&cold).ok_or_else(no_writer)?,
            Head::Hot { .. } => {
                let won = Won::failover(Arc::clone(&log), self.store.as_ref(), db, head).await?;
                let seat = Seat {
                    log: Arc::clone(&log), segment: won.segment, tail: won.tail, epoch: Epoch(won.version.0),
                    witnessed: Arc::clone(&database.witnessed),
                };
                database.db_log = database.db_log.seated(seat);
                won.root
            }
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        let root = match opening {
            Some(opening) => opening,
            None => root.decode()?,
        };
        let state = Committed::from_cold(db_id, &database.catalogs, &root).await?;
        database.install_committed(state);
        database.read_fresh(FreshProbe::new(log, db));
        if database.db_log.seat().is_some() {
            database.refresh().await?;
        }
        Ok(database)
    }
}
