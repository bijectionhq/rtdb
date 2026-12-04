//! The cell's test fixture: storage and writer doubles, and a cell of nodes over memory logs, for the cell's gate
//! tests and for the control process's tests of the acts it sends.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_directory::{Cell, Db, DueKind, DueMarker, Expect, FileStore, MemberRecord, Millis, NameRecord, NodeId, Pool, Registers, Tier, now_ms};
use rtdb_logkeeper::log::memory::MemoryLog;
use rtdb_logkeeper::log::{
    Appended, BoxFuture, Checkpoint, CheckpointEvidence, DbId, DbRef, Digest32, DurablePoint, EMPTY_CHAIN, FenceCertificate, Fresh, Head, HeadVersion,
    FetchedRoot, IdentityVerifier, Log, LogError, LogLimits, LogResult, Lsn, Member, Next, Page, Predecessor, Query, Record, RootBasis, RootFetch, SegmentId,
    SegmentRef, Versioned, Witnessed, WriterKey, root_digest,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::edge::{Control, Edge, Next as EdgeNext, writer_digest};
use crate::decide::{LOSS_UNDECLARED, LossEvidence, NOT_LOST, Outcome};
use crate::lifecycle::{CellLifecycle, Options, Timing};
use crate::seam::{ChildWindow, Durable, ForkAt, ForkPoint, Fut, Owed, ReadableFloor, RestorableRange, RestoreMark, RestorePoints, SourceDeclaration, SourcePoll, Storage, Writer};
use crate::timers::{LocalRequests, Runner};
use crate::{Logs, db_id, pool_id};

/// What the fake storage holds of a database's newest flush.
#[derive(Clone)]
struct Flushed {
    checkpoint: Checkpoint,
    root: Bytes,
}

pub fn key(n: u8) -> WriterKey { WriterKey([n; 32]) }

fn ok<T: Send + 'static>(value: T) -> Fut<'static, T> { Box::pin(async move { Ok(value) }) }

/// The marker every fake restore answers.
pub const RESTORED: RestoreMark = RestoreMark { cap: 1, at: 2, cap_time_micros: None };

// -------------------------------------------------------------------------------------------------
// Storage and writer doubles

struct FakeWriter {
    log: Arc<dyn Log>,
    db: DbId,
    version: HeadVersion,
    segment: SegmentRef,
    owed: Arc<Mutex<Vec<Owed>>>,
    end: Mutex<(Lsn, Digest32)>,
    /// The history window, shared with the storage double (storage keeps it in the database's fold).
    window: Arc<Mutex<Duration>>,
    /// Each database's birth window, shared with the storage double.
    born: Arc<Mutex<HashMap<Db, Duration>>>,
    witness: Arc<Witness>,
    /// The segments whose writer storage withdrew on its own (an adapter handoff), shared with the storage double.
    withdrawn: Arc<Mutex<Vec<SegmentId>>>,
    /// Each database's newest flushed checkpoint, shared with the storage double.
    flushed: Arc<Mutex<HashMap<Db, Flushed>>>,
    /// The storage double's object store.
    objects: Arc<rtdb_storage::MemoryStore>,
    /// The root objects storage writes, shared with the storage double.
    roots: Arc<FakeRoots>,
    reclaims: Arc<Reclaims>,
    /// The Store closure pages still to scan, shared with the storage double: a stand-in for the fold's scan routes.
    closure_pages: Arc<std::sync::atomic::AtomicUsize>,
    /// What every database's fold holds of its source, shared with the storage double.
    source_fold: Arc<Mutex<SourceFold>>,
    /// The writer key of the node this writer runs on.
    writer: WriterKey,
    /// Set while every park fails, as one whose node stops between its source bind and its park.
    refuse_park: Arc<AtomicBool>,
}

/// A source the writer double bound: what the database's fold would hold.
#[derive(Clone, Debug, PartialEq)]
pub struct BoundSource {
    pub source: SourceDeclaration,
    pub cursor: Option<rtdb_db::SourceCursor>,
}

/// What the databases' folds hold of their sources, as the writer double appends source commands: each database's
/// binding, the receipt of each command under its retry key, and every command that applied, in order, with the node
/// whose writer appended it. A repeat under a key answers its receipt and applies nothing.
#[derive(Debug, Default)]
pub struct SourceFold {
    pub bound: HashMap<Db, BoundSource>,
    receipts: HashMap<(Db, Vec<u8>), u64>,
    pub applied: Vec<AppliedSourceCommand>,
}

/// One source command a writer applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppliedSourceCommand {
    pub db: Db,
    pub bind: bool,
    pub writer: WriterKey,
}

impl SourceFold {
    /// Applies a command of `db`'s writer `writer` under `retry_key`, or answers the receipt a repeat finds: the
    /// position of the record that applied it.
    fn apply(&mut self, db: Db, writer: WriterKey, retry_key: Vec<u8>, command: impl FnOnce(&mut HashMap<Db, BoundSource>) -> Result<()>, bind: bool) -> Result<u64> {
        if let Some(at) = self.receipts.get(&(db, retry_key.clone())) { return Ok(*at); }
        command(&mut self.bound)?;
        self.applied.push(AppliedSourceCommand { db, bind, writer });
        let at = self.applied.len() as u64;
        self.receipts.insert((db, retry_key), at);
        Ok(at)
    }
}

/// The source kind no node of the double registers: a binding of it is refused before anything is folded.
pub const UNREGISTERED_SOURCE_KIND: &str = "unregistered";

/// The reclaim passes every writer runs, shared with the storage double: `owed` stands in for a fold that revoked a
/// custody group whose key is not destroyed, and a pass fails while `failing` is set, as one whose key home cannot
/// destroy it does.
#[derive(Default)]
struct Reclaims {
    owed: AtomicBool,
    failing: AtomicBool,
    passed: std::sync::atomic::AtomicUsize,
}

/// The root objects storage writes, as the log's root fetch reads them: each flush's root, and the root each `Cold` or
/// `End` head names, written by the park, move or fork that installs it.
#[derive(Default)]
struct FakeRoots(Mutex<HashMap<(DbRef, Digest32), FetchedRoot>>);

impl FakeRoots {
    fn put(&self, root: FetchedRoot) {
        self.0.lock().insert((root.db.clone(), root_digest(&root.bytes)), root);
    }

    /// The root object `head`, of `db`, names, if it names one.
    fn head(&self, db: DbRef, head: &Head) {
        match head {
            Head::Cold { root, through, chain, basis, .. } | Head::End { root: Some(root), end: through, chain, basis, .. } => {
                self.put(FetchedRoot { bytes: root.clone(), db, through: *through, chain: *chain, basis: basis.clone() });
            }
            _ => {}
        }
    }
}

impl RootFetch for FakeRoots {
    fn fetch_root(&self, db: &DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        self.0.lock().get(&(db.clone(), *digest)).cloned()
    }
}

/// Storage's birth-window check: a window of zero or past 35 days is refused before anything is written.
fn birth_window(window: Duration) -> Result<Duration> {
    if window.is_zero() || window > rtdb_db::MAX_HISTORY_WINDOW {
        return Err(Anomaly::incorrect("rtdb.multi/history-window", "birth window out of bounds"));
    }
    Ok(window)
}

/// Wakes and parks `db` on `node`: the checkpoint its parked head now carries, its newest durable point.
pub async fn parked_checkpoint(node: &Node, db: Db) -> Checkpoint {
    assert_eq!(node.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(node.lifecycle.park(db).await.expect("park"), Outcome::Done);
    head(&node.log, db).await.head.checkpoint().cloned().expect("a park from Hot carries a checkpoint")
}

/// The system time the fakes record for a cut at `position`.
pub fn cut_time_at(position: u64) -> Option<i64> { (position > 0).then(|| position as i64 * 100) }

/// The cut the storage double reads every birth root at.
pub const ROOT_CUT: rtdb_directory::SurvivingCut = rtdb_directory::SurvivingCut { position: 42, time_micros: Some(4_200) };

/// The root bytes the fakes cut through `through`: a park's and a flush's alike, so a checkpoint's root is known from
/// its position.
fn root_at(through: Lsn) -> Bytes { Bytes::from(format!("root@{}", through.0)) }

/// A fork child's root: its resolved window, recorded as its birth window.
/// Its basis is `Fork` over `parent`, the checkpoint the inherited root carries, capped at its `through`.
async fn born_child(
    objects: &rtdb_storage::MemoryStore, born: &Mutex<HashMap<Db, Duration>>, parent: Db, child: Db, parent_window: Duration,
    window: ChildWindow, from: Checkpoint,
) -> Result<ForkPoint> {
    let resolved = birth_window(window.of(parent_window))?;
    born.lock().insert(child, resolved);
    let cap = from.through;
    let basis = RootBasis::Fork { parent: Box::new(from), cap };
    let root = rtdb_db::ColdRoot::Fork(rtdb_db::ForkRoot {
        parent: parent.0, at: cap.0, root: [0; 32], cut: rtdb_db::ForkCut::Head, depth: 1, window: resolved,
    });
    let cold = rtdb_db::ColdImage::of(&root, basis.clone())?;
    rtdb_db::put_birth_root(objects, child.0, &cold).await?;
    Ok(ForkPoint { fork_root: cold.root, basis })
}

/// The keeper witness of a writer's newest append, waiting for an append to fold it (storage's `witnessed`).
#[derive(Default)]
struct Witness {
    pending_since: Mutex<Option<tokio::time::Instant>>,
    beacons: std::sync::atomic::AtomicUsize,
}

impl FakeWriter {
    /// Fences the writer's segment and takes the end and chain digest a quorum of its keepers signed.
    async fn fenced(&self) -> Result<(Lsn, Digest32)> {
        let certificate = self.log.fence(&self.segment).await.map_err(crate::lifecycle::log_error)?;
        match certificate.check(&self.segment, self.log.verifier()) {
            Ok((end, chain, true)) => Ok((end, chain)),
            _ => Err(Anomaly::fault("rtdb/fence-certificate", "The fence's certificate does not hold a quorum")),
        }
    }

    /// A flush: one record appended after the segment's committed end, and a `Committed` checkpoint over the root cut
    /// through it, which storage keeps as the database's newest durable point.
    async fn flush(&self) -> Result<Checkpoint> {
        let error = crate::lifecycle::log_error;
        let query = self.log.query(&self.segment).await.map_err(error)?;
        let at = Lsn(query.commit.0.saturating_add(1).max(self.segment.genesis.base.0));
        let appended = self.log.append(&self.segment, at, vec![Record::plain(Bytes::from_static(b"flush"))]).await.map_err(error)?;
        let last_masking = self.log.query(&self.segment).await.map_err(error)?.last_masking;
        let root = root_at(appended.end);
        let checkpoint = self.log.checkpoint(&self.segment, appended.end, root_digest(&root), last_masking).map_err(error)?;
        self.roots.put(FetchedRoot {
            bytes: root.clone(), db: checkpoint.db.clone(), through: checkpoint.through, chain: checkpoint.chain,
            basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
        });
        self.flushed.lock().insert(Db(self.db.0), Flushed { checkpoint: checkpoint.clone(), root });
        Ok(checkpoint)
    }
}

impl Writer for FakeWriter {
    fn stop(&self) -> Fut<'_, ()> { ok(()) }

    fn fence_for_move(&self) -> Fut<'_, Lsn> {
        Box::pin(async move { Ok(self.fenced().await?.0) })
    }

    fn needs_reseal(&self) -> bool { self.log.needs_reseal(self.segment.id) }

    fn withdrawn(&self) -> bool { self.withdrawn.lock().contains(&self.segment.id) }

    fn park_cold(&self) -> Fut<'_, Vec<Owed>> {
        Box::pin(async move {
            if self.refuse_park.load(Ordering::SeqCst) {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/park", "The writer's node stopped before it parked"));
            }
            // Logkeeper refuses the park's appends `Expired` once the segment is `D_SEG` old.
            if self.log.needs_reseal(self.segment.id) {
                return Err(crate::lifecycle::log_error(LogError::Expired));
            }
            let end = self.fenced().await?;
            *self.end.lock() = end;
            Ok(self.owed.lock().clone())
        })
    }

    fn seal_parked(&self) -> Fut<'_, Versioned> {
        Box::pin(async move {
            let (through, chain) = *self.end.lock();
            let root = root_at(through);
            self.log.seal(self.db, self.version, Next::Cold { root, through, chain, leaves: Vec::new(), last_masking: Lsn(0) }).await
                .map_err(crate::lifecycle::log_error)
        })
    }

    fn restore_to(&self, _as_of_micros: i64) -> Fut<'_, Option<RestoreMark>> { ok(Some(RESTORED)) }
    /// The parent's window is the one its fold holds: the one last set, else the one it was born with.
    /// The parent writes throughout: a flush cuts the root the child inherits.
    fn fork_root(&self, child: Db, _from: ForkAt, window: ChildWindow) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let set = *self.window.lock();
            let parent = if set.is_zero() {
                self.born.lock().get(&Db(self.db.0)).copied().unwrap_or(rtdb_db::DEFAULT_HISTORY_WINDOW)
            } else {
                set
            };
            birth_window(window.of(parent))?;
            let from = self.flush().await?;
            born_child(&self.objects, &self.born, Db(self.db.0), child, parent, window, from).await
        })
    }
    fn cut_time(&self, position: u64) -> Fut<'_, Option<i64>> { ok(cut_time_at(position)) }
    fn set_history_window(&self, window: Duration) -> Fut<'_, ()> {
        *self.window.lock() = window;
        ok(())
    }
    fn bind_source(&self, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<rtdb_db::SourceCursor>) -> Fut<'_, u64> {
        let db = Db(self.db.0);
        let applied = self.source_fold.lock().apply(db, self.writer, retry_key, |bound| {
            if source.kind == UNREGISTERED_SOURCE_KIND { return Err(rtdb_db::unknown_source_kind(&source.kind)); }
            bound.insert(db, BoundSource { source, cursor });
            Ok(())
        }, true);
        Box::pin(async move { applied })
    }
    fn unbind_source(&self, retry_key: Vec<u8>) -> Fut<'_, ()> {
        let db = Db(self.db.0);
        let applied = self.source_fold.lock().apply(db, self.writer, retry_key, |bound| match bound.remove(&db) {
            Some(_) => Ok(()),
            None => Err(Anomaly::incorrect("rtdb/source-not-owner", "Only the database that bound the source runs it")),
        }, false);
        Box::pin(async move { applied.map(drop) })
    }
    fn restore_points(&self) -> Fut<'_, RestorePoints> {
        let history_window_secs = self.window.lock().as_secs();
        ok(RestorePoints {
            readable_floor: ReadableFloor { system_time_micros: 1, history_window_secs },
            restorable: RestorableRange { from_micros: 2, through_micros: 3 },
        })
    }
    fn owed(&self) -> Fut<'_, Vec<Owed>> { let owed = self.owed.lock().clone(); ok(owed) }
    fn reclaim(&self) -> Fut<'_, ()> {
        if self.reclaims.failing.load(Ordering::SeqCst) {
            return Box::pin(async { Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/key-home", "The key home is unavailable")) });
        }
        self.reclaims.owed.store(false, Ordering::SeqCst);
        self.reclaims.passed.fetch_add(1, Ordering::SeqCst);
        ok(())
    }
    fn reclaim_due(&self) -> bool { self.reclaims.owed.load(Ordering::SeqCst) }
    fn scan_store_closure(&self) -> Fut<'_, bool> {
        ok(self.closure_pages.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |pages| pages.checked_sub(1)).is_ok())
    }
    fn unflushed_bytes(&self) -> u64 { 0 }
    fn witness_beacon_due(&self, beta: Duration) -> bool {
        self.witness.pending_since.lock().is_some_and(|since| since.elapsed() >= beta)
    }
    fn witness_beacon(&self) -> Fut<'_, ()> {
        *self.witness.pending_since.lock() = None;
        self.witness.beacons.fetch_add(1, Ordering::SeqCst);
        ok(())
    }
    fn close(&self) -> Fut<'_, ()> { ok(()) }
}

#[derive(Default)]
pub struct FakeStorage {
    /// What every database's fold owes: shared with its writers, as storage's `due()` reads the folded head.
    owed: Arc<Mutex<Vec<Owed>>>,
    /// The history window every database's fold holds.
    window: Arc<Mutex<Duration>>,
    /// Each database's birth window: the one its `Cold{Empty}` or `ForkRoot` names.
    born: Arc<Mutex<HashMap<Db, Duration>>>,
    /// The pending keeper witness every writer shares.
    witness: Arc<Witness>,
    /// The heads `may_serve` reads a loss successor's parent from: the first node's log.
    heads: Mutex<Option<Arc<dyn Log>>>,
    refuse_close: AtomicBool,
    /// Each fork edge closed, `(parent, child)`.
    closed_edges: Mutex<Vec<(Db, Db)>>,
    /// Each database whose root objects a `collect` timer retired.
    collected: Mutex<Vec<Db>>,
    /// Each database a `dispose` timer disposed.
    pub disposed: Mutex<Vec<Db>>,
    /// What each database's source poll answers; a database absent here runs no source.
    pub sources: Mutex<HashMap<Db, SourcePoll>>,
    /// The segments whose writer an adapter handoff withdrew.
    withdrawn: Arc<Mutex<Vec<SegmentId>>>,
    /// Each declared loss's successor `D′` a root was cut for.
    pub successors: Mutex<Vec<Db>>,
    /// Each database's newest flushed checkpoint, which its writers cut.
    flushed: Arc<Mutex<HashMap<Db, Flushed>>>,
    /// Where birth roots, birth records and lineage manifests live, written through storage's own functions: what a
    /// never-flushed database's loss reads and writes.
    objects: Arc<rtdb_storage::MemoryStore>,
    /// The root objects storage writes, which every node's log fetches checkpoint roots from.
    roots: Arc<FakeRoots>,
    reclaims: Arc<Reclaims>,
    /// The Store closure pages still to scan, shared with the storage double: a stand-in for the fold's scan routes.
    closure_pages: Arc<std::sync::atomic::AtomicUsize>,
    /// What every database's fold holds of its source, which its writers bind and unbind.
    pub source_fold: Arc<Mutex<SourceFold>>,
    /// Set while every writer's park fails.
    pub refuse_park: Arc<AtomicBool>,
}

const LOSS: &str = "loss:";

impl FakeStorage {
    fn writer(&self, db: Db, log: Arc<dyn Log>, won: &Versioned) -> Arc<dyn Writer> {
        let segment = won.head.segment().expect("opened on a head that is not Hot");
        Arc::new(FakeWriter {
            log, db: db_id(db), version: won.version, segment, owed: Arc::clone(&self.owed), end: Mutex::new((Lsn(0), EMPTY_CHAIN)),
            window: Arc::clone(&self.window), born: Arc::clone(&self.born), witness: Arc::clone(&self.witness),
            withdrawn: Arc::clone(&self.withdrawn), flushed: Arc::clone(&self.flushed), objects: Arc::clone(&self.objects),
            roots: Arc::clone(&self.roots), reclaims: Arc::clone(&self.reclaims), closure_pages: Arc::clone(&self.closure_pages),
            source_fold: Arc::clone(&self.source_fold), refuse_park: Arc::clone(&self.refuse_park),
            writer: match &won.head { Head::Hot { writer, .. } => *writer, _ => unreachable!("opened on a head that is not Hot") },
        })
    }

    /// `db`'s newest checkpoint: a writer's flush, the one its head's basis carries (a park or an end), or the one a
    /// `Hot` head's genesis continues, whichever reaches furthest.
    async fn newest(&self, db: Db) -> Result<Option<Flushed>> {
        let heads = self.heads.lock().clone();
        let mut found = self.flushed.lock().get(&db).cloned();
        let head = match heads {
            Some(heads) => match heads.head(db_id(db)).await {
                Ok(read) => Some(read.head),
                Err(LogError::NotFound) => None,
                Err(error) => return Err(crate::lifecycle::log_error(error)),
            },
            None => None,
        };
        let carried = match &head {
            Some(Head::Hot { genesis, .. }) => match &genesis.predecessor {
                Predecessor::Checkpoint(checkpoint) => Some((**checkpoint).clone()),
                Predecessor::Segment { checkpoint: Some(checkpoint), .. } => Some((**checkpoint).clone()),
                _ => None,
            },
            Some(head) => head.checkpoint().cloned(),
            None => None,
        };
        if let Some(checkpoint) = carried
            && found.as_ref().is_none_or(|found| found.checkpoint.through < checkpoint.through)
        {
            found = Some(Flushed { root: root_at(checkpoint.through), checkpoint });
        }
        Ok(found)
    }
}

impl Storage for FakeStorage {
    fn empty_root(&self, db: Db, window: Duration) -> Fut<'_, Bytes> {
        let window = birth_window(window);
        if let Ok(window) = window { self.born.lock().insert(db, window); }
        Box::pin(async move {
            let cold = rtdb_db::ColdImage::empty(window?)?;
            rtdb_db::put_birth_root(self.objects.as_ref(), db.0, &cold).await?;
            Ok(cold.root)
        })
    }

    fn open_writer(&self, db: Db, log: Arc<dyn Log>, won: Versioned, _previous: Head) -> Fut<'_, Arc<dyn Writer>> {
        ok(self.writer(db, log, &won))
    }

    fn reseal_writer(&self, db: Db, log: Arc<dyn Log>) -> Fut<'_, (HeadVersion, Arc<dyn Writer>)> {
        Box::pin(async move {
            let won = log.reseal(db_id(db), None).await.map_err(crate::lifecycle::log_error)?;
            Ok((won.version, self.writer(db, log, &won)))
        })
    }

    /// The root's loss parent stands for the fold's `lost_parent()`, read as the node's storage reads it: a fork root cut
    /// `DeclaredLoss` names it as its parent (or, for the fake's checkpointed successors, a `loss:` root); the successor
    /// serves once that parent's checked lost `End` names it.
    fn may_serve(&self, db: Db, root: &Bytes) -> Fut<'_, bool> {
        let parent = match rtdb_db::ColdRoot::decode(root) {
            Ok(root) if root.lost().is_some() => root.lost().map(Db),
            _ => std::str::from_utf8(root).ok().and_then(|root| root.strip_prefix(LOSS))
                .and_then(|parent| uuid::Uuid::try_parse(parent).ok()).map(Db),
        };
        let heads = self.heads.lock().clone();
        Box::pin(async move {
            let Some(parent) = parent else { return Ok(true) };
            let Some(heads) = heads else { return Ok(false) };
            let head = match heads.head(db_id(parent)).await {
                Ok(versioned) => versioned.head,
                Err(LogError::NotFound) => return Ok(false),
                Err(error) => return Err(crate::lifecycle::log_error(error)),
            };
            crate::lifecycle::checked(heads.as_ref(), db_id(parent), &head)?;
            Ok(matches!(head, Head::End { successor: Some((_, named)), lost: true, .. } if named == db_id(db)))
        })
    }

    fn cold_restore(&self, _db: Db, _log: Arc<dyn Log>, _as_of: i64) -> Fut<'_, Option<RestoreMark>> { ok(Some(RESTORED)) }

    /// A parked parent forks from its newest checkpoint; one that never flushed has none to fork from.
    fn cold_fork_root(&self, parent: Db, child: Db, _at: ForkAt, window: ChildWindow) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let parent_window = self.born.lock().get(&parent).copied().unwrap_or(rtdb_db::DEFAULT_HISTORY_WINDOW);
            birth_window(window.of(parent_window))?;
            let Some(from) = self.newest(parent).await? else {
                return Err(Anomaly::unsupported("rtdb/fork-unrooted", format!("{parent} has no root of its own to fork from")));
            };
            born_child(&self.objects, &self.born, parent, child, parent_window, window, from.checkpoint).await
        })
    }

    fn cold_cut_time(&self, _db: Db, position: u64) -> Fut<'_, Option<i64>> { ok(cut_time_at(position)) }

    /// The newest checkpoint, else the birth basis and birth root, as storage's `durable_point` reads them.
    fn durable(&self, db: Db) -> Fut<'_, Option<Durable>> {
        Box::pin(async move {
            if let Some(flushed) = self.newest(db).await? {
                return Ok(Some(Durable { point: DurablePoint::Checkpoint(Box::new(flushed.checkpoint)), root: flushed.root }));
            }
            Ok(rtdb_db::durable_point(self.objects.as_ref(), db.0).await?.map(|(point, root)| Durable { point, root }))
        })
    }

    /// Over a checkpoint, a `loss:` root on `Fork { durable, cap }`; over a birth basis, storage's own
    /// `put_unflushed_loss_successor`.
    fn loss_successor_root(&self, lost: Db, durable: DurablePoint, successor: Db) -> Fut<'_, ForkPoint> {
        self.successors.lock().push(successor);
        Box::pin(async move {
            if let DurablePoint::Checkpoint(durable) = durable {
                let cap = durable.through;
                return Ok(ForkPoint { fork_root: Bytes::from(format!("{LOSS}{lost}")), basis: RootBasis::Fork { parent: durable, cap } });
            }
            let (cold, basis) = rtdb_db::put_unflushed_loss_successor(self.objects.as_ref(), lost.0, successor.0).await?;
            Ok(ForkPoint { fork_root: cold.root, basis })
        })
    }

    fn birth_cut(&self, _db: Db) -> Fut<'_, rtdb_directory::SurvivingCut> { ok(ROOT_CUT) }

    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> {
        if self.refuse_close.load(Ordering::SeqCst) {
            return Box::pin(async { Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/storage-unavailable", "edge close refused")) });
        }
        self.closed_edges.lock().push((parent, child));
        ok(())
    }

    fn dispose(&self, ended: rtdb_db::LogEnded) -> Fut<'_, Option<Millis>> {
        self.disposed.lock().push(Db(ended.db()));
        ok(None)
    }

    /// A database is tombstoned once a `dispose` timer disposed it.
    fn disposed(&self, db: Db) -> Fut<'_, bool> {
        let disposed = self.disposed.lock().contains(&db);
        ok(disposed)
    }

    fn collect(&self, db: Db) -> Fut<'_, ()> {
        self.collected.lock().push(db);
        ok(())
    }
    fn erase(&self, _db: Db) -> Fut<'_, ()> { ok(()) }

    fn source_poll(&self, db: Db) -> Fut<'_, SourcePoll> { ok(self.sources.lock().get(&db).copied().unwrap_or(SourcePoll::Unbound)) }
}

// -------------------------------------------------------------------------------------------------
// Logs

/// What a [`Hooked`] log does to each head it reads back.
type Forge = Arc<dyn Fn(Head) -> Head + Send + Sync>;

/// A log that runs a hook before its next seal: to interleave another node's act, or to observe what was durable
/// when the CAS was issued. It can also alter every head it reads back, as a writer of the register could, whose CAS
/// never inspects the value it installs.
struct Hooked {
    inner: Arc<dyn Log>,
    before_seal: Mutex<Option<BeforeSeal>>,
    forge: Mutex<Option<Forge>>,
    /// Where the root of each `Cold` or `End` head this log installs is written, as storage writes it.
    roots: Option<Arc<FakeRoots>>,
}

/// What a [`Hooked`] log runs before its next seal.
type BeforeSeal = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

impl Hooked {
    fn new(inner: Arc<dyn Log>) -> Arc<Self> { Arc::new(Self {
            inner, before_seal: Mutex::new(None), forge: Mutex::new(None), roots: None,
        }) }

    /// `inner`, fetching checkpoint roots from `roots` and writing there the root of each `Cold` or `End` head it installs.
    fn rooted(inner: Arc<dyn Log>, roots: Arc<FakeRoots>) -> Arc<Self> {
        inner.set_root_fetch(Arc::clone(&roots) as Arc<dyn RootFetch>);
        Arc::new(Self { inner, before_seal: Mutex::new(None), forge: Mutex::new(None), roots: Some(roots) })
    }

    /// Writes `installed`'s root, as the storage that installed it does.
    fn installed(&self, db: DbId, installed: LogResult<Versioned>) -> LogResult<Versioned> {
        if let (Some(roots), Ok(installed)) = (&self.roots, &installed) {
            roots.head(self.inner.db_ref(db), &installed.head);
        }
        installed
    }

    fn before_seal(&self, hook: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) { *self.before_seal.lock() = Some(Box::new(hook)); }

    fn forge(&self, forge: impl Fn(Head) -> Head + Send + Sync + 'static) { *self.forge.lock() = Some(Arc::new(forge)); }
}

/// The fence certificate a `Cold` or `End` head's `Sealed` checkpoint carries, if any.
fn sealed_certificate(head: &mut Head) -> Option<&mut FenceCertificate> {
    let (Head::Cold { basis: RootBasis::Checkpoint(checkpoint), .. } | Head::End { basis: RootBasis::Checkpoint(checkpoint), .. }) = head
    else { return None };
    match &mut checkpoint.evidence {
        CheckpointEvidence::Sealed { fence_certificate, .. } => Some(fence_certificate),
        CheckpointEvidence::Committed { .. } => None,
    }
}

/// A `Cold` or `End` whose basis certificate's first reply no longer verifies under its member's CA-bound identity.
fn forged_signature(mut head: Head) -> Head {
    if let Some(certificate) = sealed_certificate(&mut head) {
        certificate.replies[0].signature.signature[0] ^= 1;
    }
    head
}

/// A `Cold` or `End` whose basis certificate keeps one reply: a minority, which only a declared loss may record.
fn forged_minority(mut head: Head) -> Head {
    if let Some(certificate) = sealed_certificate(&mut head) {
        certificate.replies.truncate(1);
    }
    head
}

impl Log for Hooked {
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        let forge = self.forge.lock().clone();
        Box::pin(async move {
            let mut read = self.inner.head(db).await?;
            if let Some(forge) = forge { read.head = forge(read.head); }
            Ok(read)
        })
    }
    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move { self.installed(db, self.inner.create(db, root).await) })
    }
    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        Box::pin(async move { self.installed(db, self.inner.adopt(db, root, through, chain, basis, last_masking, after).await) })
    }
    fn verifier(&self) -> &dyn IdentityVerifier { self.inner.verifier() }
    fn set_root_fetch(&self, roots: Arc<dyn RootFetch>) { self.inner.set_root_fetch(roots) }
    fn db_ref(&self, db: DbId) -> DbRef { self.inner.db_ref(db) }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        let hook = self.before_seal.lock().take();
        Box::pin(async move {
            if let Some(hook) = hook { hook().await; }
            self.installed(db, self.inner.seal(db, expected, next).await)
        })
    }

    fn reseal(&self, db: DbId, checkpoint: Option<Checkpoint>) -> BoxFuture<'_, LogResult<Versioned>> { self.inner.reseal(db, checkpoint) }
    fn limits(&self) -> Option<LogLimits> { self.inner.limits() }
    fn needs_reseal(&self, segment: SegmentId) -> bool { self.inner.needs_reseal(segment) }
    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        self.inner.append(segment, at, records)
    }
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> { self.inner.query(segment) }
    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>> { self.inner.fresh(db) }
    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> {
        self.inner.genesis(segment, members)
    }
    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> {
        self.inner.predecessor(segment)
    }
    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>> {
        self.inner.read(segment, from, max)
    }
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>> { self.inner.fence(segment) }
    fn checkpoint(&self, segment: &SegmentRef, through: Lsn, root: Digest32, last_masking: Lsn) -> LogResult<Checkpoint> {
        self.inner.checkpoint(segment, through, root, last_masking)
    }
    fn committed_seal(&self, segment: &SegmentRef, through: Lsn) -> LogResult<rtdb_logkeeper::log::BatchSeal> {
        self.inner.committed_seal(segment, through)
    }
    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a Checkpoint) -> BoxFuture<'a, LogResult<()>> {
        self.inner.drop_segment(segment, coverage)
    }
    fn witness(&self, nonce: [u8; 32]) -> BoxFuture<'_, LogResult<Witnessed>> { self.inner.witness(nonce) }
}

struct Pools(HashMap<Pool, Arc<dyn Log>>);

impl Logs for Pools {
    fn of(&self, pool: &Pool) -> Result<Arc<dyn Log>> {
        self.0.get(pool).cloned().ok_or_else(|| Anomaly::incorrect("test", format!("no log for {pool}")))
    }
}

// -------------------------------------------------------------------------------------------------
// A cell

pub struct Node {
    pub lifecycle: Arc<CellLifecycle>,
    pub log: Arc<dyn Log>,
}

pub fn node(registers: &Registers, storage: &Arc<FakeStorage>, logs: Vec<(Pool, Arc<dyn Log>)>, name: &str, me: WriterKey) -> Node {
    let logs: Vec<(Pool, Arc<dyn Log>)> = logs.into_iter()
        .map(|(pool, log)| (pool, Hooked::rooted(log, Arc::clone(&storage.roots)) as Arc<dyn Log>)).collect();
    let pool = logs[0].0.clone();
    let log = Arc::clone(&logs[0].1);
    storage.heads.lock().get_or_insert_with(|| Arc::clone(&log));
    let options = Options {
        cell: Cell::new("c"), pool, node: NodeId::new(name), me, timing: Timing::default(),
    };
    let storage: Arc<dyn Storage> = Arc::clone(storage) as Arc<dyn Storage>;
    let lifecycle = CellLifecycle::new(registers.clone(), Arc::new(Pools(logs.into_iter().collect())), storage, options).expect("lifecycle");
    Node { lifecycle, log }
}

pub fn registers() -> Registers { Registers::new(Arc::new(FileStore::in_memory())) }

pub fn pool(name: &str) -> Pool { Pool::new(name) }

pub async fn head(log: &Arc<dyn Log>, db: Db) -> Versioned { log.head(db_id(db)).await.expect("head") }

async fn created(node: &Node, name: &str) -> Db {
    match node.lifecycle.create(name, rtdb_db::DEFAULT_HISTORY_WINDOW).await.expect("create") {
        Outcome::Created { db } => db,
        other => panic!("create answered {other:?}"),
    }
}

async fn advertise(registers: &Registers, pool: &Pool, name: &str, me: WriterKey) {
    let record = MemberRecord {
        role: rtdb_directory::MemberRole::Node, zone: "a".into(), addr: format!("{name}:7000"), key_digest: writer_digest(me), peer_cache: None, cache: None,
        reads_up_to: 1, draining: false, utilization: 0.0, expires_at: now_ms() + 3_600_000,
    };
    registers.advertise_member(pool, &NodeId::new(name), &record).await.expect("advertise");
}

async fn markers(registers: &Registers, pool: &Pool, db: Db, kind: DueKind) -> Vec<DueMarker> {
    registers.markers_of(pool, &db.to_string()).await.expect("markers").into_iter().filter(|marker| marker.kind == kind).collect()
}

// -------------------------------------------------------------------------------------------------
// Timers and declared loss

pub fn runner_of(registers: &Registers, storage: &Arc<FakeStorage>, pool: &Pool, node: &Node, me: &str) -> Runner {
    Runner {
        registers: registers.clone(), pool: pool.clone(), me: crate::rank::uncached(me), log: Arc::clone(&node.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&node.lifecycle), storage: Arc::clone(storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    }
}

/// Fires every `dispose` marker of `db`, once each.
pub async fn fire_disposals(registers: &Registers, runner: &Runner, pool: &Pool, db: Db) {
    for marker in markers(registers, pool, db, DueKind::Dispose).await {
        runner.fire(&marker, now_ms()).await.expect("dispose");
    }
}

pub fn evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2], terminated: vec!["i-0abc".into(), "i-0def".into()],
        statement: "both instances terminated in the console".into(), confirmed: true,
    }
}

#[cfg(test)]
mod tests;
