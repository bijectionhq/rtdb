//! One cell's head register over one storage domain, for tests (`test-util`).
//!
//! Databases are born `Cold`, a writer is woken or failed over by a seal of its own key, and a reader opens from the
//! root the head names, or from the newest root object and the segments above it while the database is awake.
//!
//! Every head write, append and fresh read a node makes through the cell is recorded, and the history is checked by
//! Logkeeper's r4 history checker when the cell's last clone drops.

use std::sync::Arc;

use rtdb_store::ObjectStore;
use rtdb_stream_log::{
    Epoch, Lsn,
    log::{
        CellId, DbId, Feed, Head, Log, Next, PoolId, Record, Versioned, WriterKey, db_ref,
        memory::MemoryLog,
        recording::{History, RecordingLog},
    },
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{
    FreshProbe, MultiDatabase, Won,
    fork::ParentRoot,
    roots::{ColdImage, ColdRoot, ForkCut, ForkRoot},
    seat::{checked_head, log_anomaly},
};
use crate::{DomainStorage, db_log::Seat, replay::Committed};

/// The node that only reads the register: it seals nothing, so its key is never a segment's writer.
const OBSERVER: u8 = 0;

/// Passive: one cell's head register and the storage domain its databases live in, as the cell's nodes act on them.
/// Node `n` writes under the key `[n; 32]`.
#[derive(Clone)]
pub struct LogCell {
    log: MemoryLog,
    history: Arc<CheckedHistory>,
    storage: DomainStorage,
    store: Arc<dyn ObjectStore>,
}

/// Checks the history it holds when dropped, unless the test is already failing.
struct CheckedHistory(Arc<History>);

impl Drop for CheckedHistory {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.0.assert_checks();
        }
    }
}

impl LogCell {
    /// `store` is the store `storage` was opened over, which holds every database's root objects.
    pub fn new(storage: DomainStorage, store: Arc<dyn ObjectStore>) -> Self {
        let history = History::new(CellId::new("cell").expect("a valid cell name"), PoolId::new("pool").expect("a valid pool name"));
        Self { log: MemoryLog::default(), history: Arc::new(CheckedHistory(history)), storage, store }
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

    /// The register as node `node` calls it, recording into the cell's history.
    pub fn handle(&self, node: u8) -> RecordingLog {
        RecordingLog::new(Arc::new(self.log.as_writer(Self::key(node))), Arc::clone(&self.history.0))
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
        super::roots::put_birth_root(self.store.as_ref(), child, cold).await?;
        self.handle(OBSERVER).create(DbId(child), cold.root.clone()).await.map_err(log_anomaly)
    }

    /// Creates `child` parked on `parent`'s root published through `at` with top-page digest `root`, read as `cut`, one
    /// fork deeper than `parent`, keeping `window` from its first cut: its root object first, then its head, adopted on
    /// a `RootBasis::Fork` naming the Logkeeper root `parent`'s head holds, when parked, or continues, when awake, which
    /// has to be at or below `at`.
    pub async fn bear_fork(&self, child: Uuid, parent: Uuid, at: u64, root: rtdb_lineage::Digest, cut: ForkCut, window: std::time::Duration) -> Result<ColdImage> {
        let parent_depth = super::roots::newest_cold(self.store.as_ref(), parent).await?.map_or(0, |root| root.depth());
        let handle = self.handle(OBSERVER);
        let head = self.head(parent).await?.head;
        let named = match head.segment() {
            Some(_) => ParentRoot::continued(self.parent_ref(parent), &handle, &head).await?,
            None => ParentRoot::parked(self.parent_ref(parent), &head)?,
        };
        if at < named.prev.through.0 {
            return Err(Anomaly::incorrect("rtdb.log-cell/fork-at", "A fork inherits a root at or above the one its basis names"));
        }
        let cold = ColdImage::of(&ColdRoot::Fork(ForkRoot {
            parent, at, root, parent_root: named.prev.root, log_through: named.prev.through, last_masking: named.last_masking,
            cut, depth: parent_depth + 1, window: super::roots::birth_window(window)?,
        }))?;
        super::roots::put_birth_root(self.store.as_ref(), child, &cold).await?;
        named.adopt_child(&handle, DbId(child), cold.root.clone()).await.map_err(log_anomaly)?;
        Ok(cold)
    }

    /// Where `db` lives in this cell, as Logkeeper names it.
    pub fn parent_ref(&self, db: Uuid) -> rtdb_stream_log::log::DbRef {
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
        checked_head(&current.head, log.verifier())?;
        let won = match current.head.clone() {
            Head::Cold { root, through, last_masking, .. } => {
                let sealed = log.seal(db, current.version, Next::Hot { writer: key }).await.map_err(log_anomaly)?;
                let segment = sealed.head.segment().ok_or_else(super::no_writer)?;
                let root = ColdImage { root, through, last_masking };
                Won { log, db, version: sealed.version, segment, root, tail: Vec::new() }
            }
            Head::Hot { writer, .. } => {
                if writer != key {
                    self.log.silence(writer);
                }
                let sealed = log.seal(db, current.version, Next::Hot { writer: key }).await.map_err(log_anomaly)?;
                Won::failover(log, self.store.as_ref(), db, sealed).await?
            }
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        let mut database = self.storage.residence(db_id).await?;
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
        checked_head(&head.head, log.verifier())?;
        let mut database = self.storage.scratch(db_id).await?;
        let root = match head.head.clone() {
            Head::Cold { root, through, last_masking, .. } => ColdImage { root, through, last_masking },
            Head::Hot { .. } => {
                let won = Won::failover(Arc::clone(&log), self.store.as_ref(), db, head).await?;
                let seat = Seat {
                    log: Arc::clone(&log), segment: won.segment, tail: won.tail, epoch: Epoch(won.version.0),
                    witnessed: Arc::clone(&database.witnessed),
                };
                database.stream = database.stream.seated(seat);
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
        if database.stream.seat().is_some() {
            database.refresh().await?;
        }
        Ok(database)
    }
}
