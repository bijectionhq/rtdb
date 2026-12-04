//! The phase 3 gate tests: one winning seal, the crash between an acknowledgement and its timer, the `awake` timer
//! before the wake's CAS, a pool move through `End{successor}`, a stale ring answered by a redirect, and a declared
//! loss's successor refused service until `D`'s lost `End` names it. Then the r4 writer seam: an orphan timer that fences a
//! silent writer's segment and fails it over, a self-seal after `Fenced`, a planned move's takeover, and an adapter
//! handoff's successor seal (won, lost to a concurrent seal, and abandoned before its seal).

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

use super::edge::{Control, Edge, Next as EdgeNext, writer_digest};
use super::lifecycle::{CellLifecycle, LOSS_UNDECLARED, LossEvidence, NOT_LOST, Options, Outcome, Timing};
use super::seam::{ChildWindow, Durable, ForkAt, ForkPoint, Fut, Owed, ReadableFloor, RestorableRange, RestoreMark, RestorePoints, Storage, Writer};
use super::timers::{LocalRequests, Runner};
use super::{Logs, db_id, pool_id};

/// What the fake storage holds of a database's newest flush.
#[derive(Clone)]
struct Flushed {
    checkpoint: Checkpoint,
    root: Bytes,
}

/// The adapter's lifecycle API over these fakes.
mod lifecycle_api;

fn key(n: u8) -> WriterKey { WriterKey([n; 32]) }

fn ok<T: Send + 'static>(value: T) -> Fut<'static, T> { Box::pin(async move { Ok(value) }) }

/// The marker every fake restore answers.
pub(crate) const RESTORED: RestoreMark = RestoreMark { cap: 1, at: 2, cap_time_micros: None };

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
}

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
async fn parked_checkpoint(node: &Node, db: Db) -> Checkpoint {
    assert_eq!(node.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(node.lifecycle.park(db).await.expect("park"), Outcome::Done);
    head(&node.log, db).await.head.checkpoint().cloned().expect("a park from Hot carries a checkpoint")
}

/// The system time the fakes record for a cut at `position`.
pub(crate) fn cut_time_at(position: u64) -> Option<i64> { (position > 0).then(|| position as i64 * 100) }

/// The cut the storage double reads every birth root at.
pub(crate) const ROOT_CUT: rtdb_directory::SurvivingCut = rtdb_directory::SurvivingCut { position: 42, time_micros: Some(4_200) };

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
        let certificate = self.log.fence(&self.segment).await.map_err(super::lifecycle::log_error)?;
        match certificate.check(&self.segment, self.log.verifier()) {
            Ok((end, chain, true)) => Ok((end, chain)),
            _ => Err(Anomaly::fault("rtdb/fence-certificate", "The fence's certificate does not hold a quorum")),
        }
    }

    /// A flush: one record appended after the segment's committed end, and a `Committed` checkpoint over the root cut
    /// through it, which storage keeps as the database's newest durable point.
    async fn flush(&self) -> Result<Checkpoint> {
        let error = super::lifecycle::log_error;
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
            // Logkeeper refuses the park's appends `Expired` once the segment is `D_SEG` old.
            if self.log.needs_reseal(self.segment.id) {
                return Err(super::lifecycle::log_error(LogError::Expired));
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
                .map_err(super::lifecycle::log_error)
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
struct FakeStorage {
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
    disposed: Mutex<Vec<Db>>,
    /// The segments whose writer an adapter handoff withdrew.
    withdrawn: Arc<Mutex<Vec<SegmentId>>>,
    /// Each declared loss's successor `D′` a root was cut for.
    successors: Mutex<Vec<Db>>,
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
                Err(error) => return Err(super::lifecycle::log_error(error)),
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
            let won = log.reseal(db_id(db), None).await.map_err(super::lifecycle::log_error)?;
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
                Err(error) => return Err(super::lifecycle::log_error(error)),
            };
            super::lifecycle::checked(heads.as_ref(), db_id(parent), &head)?;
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

    fn dispose(&self, db: Db) -> Fut<'_, Option<Millis>> {
        self.disposed.lock().push(db);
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

struct Node {
    lifecycle: Arc<CellLifecycle>,
    log: Arc<dyn Log>,
}

fn node(registers: &Registers, storage: &Arc<FakeStorage>, logs: Vec<(Pool, Arc<dyn Log>)>, name: &str, me: WriterKey) -> Node {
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

fn registers() -> Registers { Registers::new(Arc::new(FileStore::in_memory())) }

fn pool(name: &str) -> Pool { Pool::new(name) }

async fn head(log: &Arc<dyn Log>, db: Db) -> Versioned { log.head(db_id(db)).await.expect("head") }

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
// Gate 1: one winning seal

/// Two nodes wake one database from the same observed head: the CAS lets exactly one install `Hot`, the loser re-reads
/// the head and redirects to the winner, and only the winner holds a writer (T1 at the control-plane level).
#[tokio::test]
async fn two_wakes_from_one_head_install_one_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let hooked = Hooked::new(Arc::new(shared.as_writer(key(2))));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::clone(&hooked) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    // y reads `Cold` at version 1, and before its CAS lands x wakes the database.
    let rival = Arc::clone(&x.lifecycle);
    hooked.before_seal(move || Box::pin(async move {
        assert_eq!(rival.wake(db, false).await.expect("x wakes"), Outcome::Writing { db });
    }));
    assert_eq!(y.lifecycle.wake(db, false).await.expect("y wakes"), Outcome::Redirect { writer: key(1) });
    let current = head(&x.log, db).await;
    assert!(matches!(current.head, Head::Hot { writer, .. } if writer == key(1)));
    assert_eq!(current.version, HeadVersion(2), "exactly one seal won");
    assert_eq!(x.lifecycle.writing(), vec![db]);
    assert!(y.lifecycle.writing().is_empty());
}

// -------------------------------------------------------------------------------------------------
// Gate 2: the awake timer exists before the wake's CAS

#[tokio::test]
async fn a_wake_creates_its_awake_timer_before_its_cas() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let hooked = Hooked::new(Arc::new(MemoryLog::default().as_writer(key(1))));
    let x = node(&registers, &storage, vec![(p.clone(), Arc::clone(&hooked) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    let observed = Arc::new(AtomicBool::new(false));
    let (seen, at_cas, pool_at_cas) = (Arc::clone(&observed), registers.clone(), p.clone());
    hooked.before_seal(move || Box::pin(async move {
        let armed = markers(&at_cas, &pool_at_cas, db, DueKind::Awake).await;
        seen.store(!armed.is_empty(), Ordering::SeqCst);
    }));
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert!(observed.load(Ordering::SeqCst), "the awake timer was durable when the CAS was issued");
}

// -------------------------------------------------------------------------------------------------
// Gate 3: a crash between an acknowledgement and its timer

/// A commit folded an erasure obligation and was acknowledged, and the node crashed before the commit-time marker was
/// put. The awake timer armed before the wake's CAS fires, another node fails the silent writer over, and its open
/// re-arms every obligation the fold holds: the erasure timer exists again before anything else is served.
#[tokio::test]
async fn an_obligation_whose_marker_was_lost_is_rearmed_by_the_failover_the_awake_timer_drives() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    // The commit: its obligation is folded, its acknowledgement sent, and its marker never put.
    let erase_by = now_ms() + 60_000;
    storage.owed.lock().push(Owed { kind: DueKind::Erasure, at: erase_by });
    assert!(markers(&registers, &p, db, DueKind::Erasure).await.is_empty());
    // x crashes: the keepers stop hearing from it.
    shared.silence(key(1));
    drop(x);
    let later = now_ms() + 3_600_000;
    let runner = Runner {
        registers: registers.clone(), pool: p.clone(), me: super::rank::uncached("y"), log: Arc::clone(&y.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&y.lifecycle), storage: Arc::clone(&storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    };
    let awake = markers(&registers, &p, db, DueKind::Awake).await;
    assert!(!awake.is_empty(), "the wake left its awake timer");
    runner.pass_prefix(awake[0].prefix(), later).await.expect("pass");
    assert!(matches!(head(&y.log, db).await.head, Head::Hot { writer, .. } if writer == key(2)), "y failed x over");
    let rearmed = markers(&registers, &p, db, DueKind::Erasure).await;
    assert_eq!(rearmed.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![erase_by]);
}

/// The commit-time sink creates the marker before it returns, so the acknowledgement that follows it is covered.
#[tokio::test]
async fn the_commit_sink_arms_an_erasure_timer_before_it_returns() {
    use rtdb_db::ObligationSink;
    let registers = registers();
    let p = pool("p");
    let db = Db(uuid::Uuid::new_v4());
    let sink = super::timers::TimerSink::new(registers.clone(), p.clone(), "x");
    let set = rtdb_db::ObligationSet {
        through: Default::default(),
        obligations: vec![rtdb_db::Obligation { at: rtdb_types::Timestamp(5_000_000), reason: rtdb_db::ObligationReason::Erase }],
    };
    sink.arm(db.0, &set).await.expect("arm");
    let armed = markers(&registers, &p, db, DueKind::Erasure).await;
    assert_eq!(armed.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![5_000]);
    // Arming again is idempotent.
    sink.arm(db.0, &set).await.expect("arm again");
    assert_eq!(markers(&registers, &p, db, DueKind::Erasure).await.len(), 1);
}

#[tokio::test]
async fn the_commit_sink_arms_a_root_cuts_collection_as_a_collect_timer() {
    use rtdb_db::ObligationSink;
    let registers = registers();
    let p = pool("p");
    let db = Db(uuid::Uuid::new_v4());
    let sink = super::timers::TimerSink::new(registers.clone(), p.clone(), "x");
    let set = rtdb_db::ObligationSet {
        through: Default::default(),
        obligations: vec![rtdb_db::Obligation { at: rtdb_types::Timestamp(60_000_000), reason: rtdb_db::ObligationReason::Collect }],
    };
    sink.arm(db.0, &set).await.expect("arm");
    assert_eq!(markers(&registers, &p, db, DueKind::Collect).await.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![60_000]);
    assert!(markers(&registers, &p, db, DueKind::Erasure).await.is_empty());
}

#[tokio::test]
async fn the_commit_sink_arms_a_failed_custody_group_revocation_as_a_sweep_that_reaches_the_writer() {
    use rtdb_db::ObligationSink;
    let registers = registers();
    let p = pool("p");
    let db = Db(uuid::Uuid::new_v4());
    let sink = super::timers::TimerSink::new(registers.clone(), p.clone(), "x");
    let set = rtdb_db::ObligationSet {
        through: Default::default(),
        obligations: vec![rtdb_db::Obligation { at: rtdb_types::Timestamp(7_000_000), reason: rtdb_db::ObligationReason::Revoke }],
    };
    sink.arm(db.0, &set).await.expect("arm");
    assert_eq!(markers(&registers, &p, db, DueKind::Sweep).await.iter().map(|marker| marker.at).collect::<Vec<_>>(), vec![7_000]);
}

// -------------------------------------------------------------------------------------------------
// Gate 4: a pool move through End{successor}

/// Two pools' logs whose keepers one cell CA issued, as in a cell: each log's verifier trusts the other's keepers, so
/// `B` admits the fence certificate of `A`'s `End` it adopts. Each memory log issues its keepers from their ids.
fn one_cell_ca() -> (MemoryLog, MemoryLog) {
    let (a, b) = (MemoryLog::default(), MemoryLog::default());
    for keeper in 0..64 {
        a.identities().issue(rtdb_logkeeper::log::KeeperId(keeper));
        b.identities().issue(rtdb_logkeeper::log::KeeperId(keeper));
    }
    (a, b)
}

#[tokio::test]
async fn a_pool_move_ends_the_old_head_with_its_successor_and_the_new_pool_adopts_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let (log_a, log_b) = one_cell_ca();
    let x = node(&registers, &storage, vec![
        (a.clone(), Arc::new(log_a.as_writer(key(1))) as Arc<dyn Log>), (b.clone(), Arc::new(log_b.as_writer(key(1))) as Arc<dyn Log>),
    ], "x", key(1));
    let y = node(&registers, &storage, vec![
        (b.clone(), Arc::new(log_b.as_writer(key(2))) as Arc<dyn Log>), (a.clone(), Arc::new(log_a.as_writer(key(2))) as Arc<dyn Log>),
    ], "y", key(2));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.route_new("n", &a, Tier::Standard).await.expect("route");
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });

    control.pool_move("n", &x.lifecycle, &y.lifecycle).await.expect("move");

    let ended = head(&x.log, db).await;
    let Head::End { end, root: Some(root), chain, basis, successor: Some((to, successor)), lost: false, last_masking } = ended.head else {
        panic!("A's head is not End with a successor");
    };
    assert_eq!((to, successor), (pool_id(&b).expect("pool"), db_id(db)));
    let adopted = head(&y.log, db).await;
    assert_eq!(adopted.head, Head::Cold { root, through: end, chain, basis, last_masking },
        "the adopted head carries the chain and root basis of the end it continues");
    assert_eq!(adopted.version, HeadVersion(ended.version.0 + 1), "B's versions continue A's");
    assert_eq!(registers.route(&Cell::new("c"), "n").await.expect("route").map(|route| route.value.pool), Some(b.clone()));
    assert!(matches!(registers.name(&a, "n").await.expect("name").map(|name| name.value), Some(NameRecord::Moved { pool }) if pool == b));
    assert_eq!(registers.name(&b, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db));
    // A answers Elsewhere; B wakes it. A repeat of the move is a no-op.
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake in A"), Outcome::Elsewhere { pool: b.clone() });
    assert_eq!(y.lifecycle.wake(db, false).await.expect("wake in B"), Outcome::Writing { db });
}

/// Pool `A` ended with a successor in `B`, read back by `B` through a register that `forge` alters: the setup of the
/// forged-`End` tests. Answers the database, `B`'s node, a node of `A` reading through the forgery, and both logs.
async fn moved_out_and_forged(forge: fn(Head) -> Head) -> (Registers, Control, Db, Node, Node, Node, Arc<dyn Log>) {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let (log_a, log_b) = (MemoryLog::default(), MemoryLog::default());
    let x = node(&registers, &storage, vec![
        (a.clone(), Arc::new(log_a.as_writer(key(1))) as Arc<dyn Log>), (b.clone(), Arc::new(log_b.as_writer(key(1))) as Arc<dyn Log>),
    ], "x", key(1));
    let forged_a = Hooked::new(Arc::new(log_a.as_writer(key(2))));
    let y = node(&registers, &storage, vec![
        (b.clone(), Arc::new(log_b.as_writer(key(2))) as Arc<dyn Log>), (a.clone(), Arc::clone(&forged_a) as Arc<dyn Log>),
    ], "y", key(2));
    let forged_a3 = Hooked::new(Arc::new(log_a.as_writer(key(3))));
    let w = node(&registers, &storage, vec![(a.clone(), Arc::clone(&forged_a3) as Arc<dyn Log>)], "w", key(3));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.route_new("n", &a, Tier::Standard).await.expect("route");
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.move_out("n", &b).await.expect("move out"), Outcome::Elsewhere { pool: b.clone() });
    let Head::End { basis: RootBasis::Checkpoint(_), .. } = head(&x.log, db).await.head else { panic!("A's End carries no certificate to forge") };
    forged_a.forge(forge);
    forged_a3.forge(forge);
    let log_a: Arc<dyn Log> = Arc::new(log_a.as_writer(key(4)));
    (registers, control, db, x, y, w, log_a)
}

/// A moved `End` whose certificate is forged is refused `rtdb/fence-certificate` by every reader of `A`'s head before
/// it acts: `B` adopts nothing and binds nothing, the route stays in `A`, and a node of `A` neither follows the
/// successor nor seals.
#[tokio::test]
async fn a_moved_end_with_a_forged_certificate_is_refused_before_anything_is_adopted_or_routed() {
    let (registers, control, db, x, y, w, log_a) = moved_out_and_forged(forged_signature).await;
    let (a, b) = (pool("a"), pool("b"));
    let ended = head(&log_a, db).await;

    let refused = control.pool_move("n", &x.lifecycle, &y.lifecycle).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/fence-certificate");
    assert!(matches!(y.log.head(db_id(db)).await, Err(LogError::NotFound)), "B adopted nothing");
    assert!(registers.name(&b, "n").await.expect("name").is_none(), "B bound nothing");
    assert_eq!(registers.route(&Cell::new("c"), "n").await.expect("route").map(|route| route.value.pool), Some(a.clone()), "the route stays in A");
    assert_eq!(y.lifecycle.adopt_moved("n", &a, db).await.unwrap_err().code, "rtdb/fence-certificate");

    // A node of A reading the forged End refuses to follow its successor, to move it again, or to drop it.
    assert_eq!(w.lifecycle.wake(db, false).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(w.lifecycle.move_db_out(db, &b).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(w.lifecycle.end(db).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(head(&log_a, db).await, ended, "A's head is as the move left it");
}

/// A certificate cut to one reply is what only a declared loss's basis may carry. On an `End` that declares no loss it
/// is a forgery, and the adopt refuses it.
#[tokio::test]
async fn a_moved_end_on_a_minority_certificate_that_declares_no_loss_is_refused() {
    let (registers, control, db, x, y, _, log_a) = moved_out_and_forged(forged_minority).await;
    let forged = forged_minority(head(&log_a, db).await.head);
    assert!(matches!(forged, Head::End { lost: false, .. }));
    assert!(forged.check_basis(&log_a.db_ref(db_id(db)), log_a.verifier(), None).is_err(), "a one-reply certificate on an End that declares no loss");
    assert_eq!(control.pool_move("n", &x.lifecycle, &y.lifecycle).await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(matches!(y.log.head(db_id(db)).await, Err(LogError::NotFound)), "B adopted nothing");
    assert!(registers.name(&pool("b"), "n").await.expect("name").is_none());
}

/// A parked head whose certificate is forged is refused before the wake's CAS, and a timer that reads it leaves its
/// marker to fire again.
#[tokio::test]
async fn a_wake_from_a_cold_head_with_a_forged_certificate_is_refused_before_its_cas() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let forged = Hooked::new(Arc::new(shared.as_writer(key(2))));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::clone(&forged) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    assert!(matches!(parked.head, Head::Cold { basis: RootBasis::Checkpoint(_), .. }), "a park from Hot records its certificate");
    forged.forge(forged_signature);

    assert_eq!(y.lifecycle.wake(db, false).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(head(&x.log, db).await, parked, "no CAS");
    assert!(y.lifecycle.writing().is_empty());

    // A sweep timer read through the forgery acts on nothing, and stays.
    let marker = DueMarker::of_db(p.clone(), now_ms(), DueKind::Sweep, db);
    registers.arm(&marker, "y").await.expect("arm");
    let runner = Runner {
        registers: registers.clone(), pool: p.clone(), me: super::rank::uncached("y"), log: Arc::clone(&y.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&y.lifecycle), storage: Arc::clone(&storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    };
    assert_eq!(runner.fire(&marker, now_ms()).await.unwrap_err().code, "rtdb/fence-certificate");
    assert_eq!(markers(&registers, &p, db, DueKind::Sweep).await.len(), 1, "the marker fires again");
    assert_eq!(head(&x.log, db).await, parked);
}

/// A sweep on an awake database runs a reclaim pass on its writer, and stays while the pass fails. One fired on a
/// node that does not write the database settles, and the writer's own tick runs the pass until it passes.
#[tokio::test]
async fn a_revocation_an_awake_writer_owes_is_reclaimed_on_its_node_wherever_the_sweep_fires() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    storage.reclaims.owed.store(true, Ordering::SeqCst);
    storage.reclaims.failing.store(true, Ordering::SeqCst);
    let sweep = DueMarker::of_db(p.clone(), now_ms(), DueKind::Sweep, db);
    registers.arm(&sweep, "x").await.expect("arm");

    let on_writer = runner_of(&registers, &storage, &p, &x, "x");
    assert_eq!(on_writer.fire(&sweep, now_ms()).await.unwrap_err().code, "rtdb/key-home");
    assert_eq!(markers(&registers, &p, db, DueKind::Sweep).await.len(), 1, "a failed pass on the writer leaves the marker");
    assert_eq!(x.lifecycle.reclaims().await, 0, "the tick's pass fails too while the key home does");

    storage.reclaims.failing.store(false, Ordering::SeqCst);
    runner_of(&registers, &storage, &p, &y, "y").fire(&sweep, now_ms()).await.expect("sweep elsewhere");
    assert!(markers(&registers, &p, db, DueKind::Sweep).await.is_empty(), "a node that does not write it settles the marker");
    assert_eq!(storage.reclaims.passed.load(Ordering::SeqCst), 0);
    assert_eq!(y.lifecycle.reclaims().await, 0, "only the writer's node runs the pass");

    assert_eq!(x.lifecycle.reclaims().await, 1, "the writer's tick runs the pass while it stays awake");
    assert!(!storage.reclaims.owed.load(Ordering::SeqCst));
    assert_eq!(x.lifecycle.reclaims().await, 0, "nothing is owed once the pass passed");
}

#[tokio::test]
async fn the_writer_tick_scans_a_store_closure_page_by_page_until_none_is_owed_and_only_on_the_writers_node() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    storage.closure_pages.store(2, Ordering::SeqCst);

    assert_eq!(y.lifecycle.closure_scans().await, 0, "a node that does not write the database scans nothing");
    assert_eq!(x.lifecycle.closure_scans().await, 1);
    assert_eq!(x.lifecycle.closure_scans().await, 1);
    assert_eq!(x.lifecycle.closure_scans().await, 0, "nothing is owed once the closure is scanned");
    assert_eq!(storage.closure_pages.load(Ordering::SeqCst), 0);
}

/// A `dispose` marker read through an `End` on a certificate short of a quorum disposes nothing and stays; read
/// through the `End` the drop sealed, it disposes the database.
#[tokio::test]
async fn a_dispose_timer_reading_an_end_on_a_minority_certificate_disposes_nothing() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let forged = Hooked::new(Arc::new(shared.as_writer(key(2))));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::clone(&forged) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.end(db).await.expect("end"), Outcome::Done);
    let ended = head(&x.log, db).await;
    assert!(matches!(ended.head, Head::End { basis: RootBasis::Checkpoint(_), lost: false, .. }), "an end from Hot records its certificate");
    forged.forge(forged_minority);
    let runner = |node: &Node, me: &str| Runner {
        registers: registers.clone(), pool: p.clone(), me: super::rank::uncached(me), log: Arc::clone(&node.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&node.lifecycle), storage: Arc::clone(&storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    };
    let armed = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(armed.len(), 1, "the drop armed its dispose timer");

    assert_eq!(runner(&y, "y").fire(&armed[0], now_ms()).await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(storage.disposed.lock().is_empty(), "nothing was disposed");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1, "the marker fires again");
    assert_eq!(head(&x.log, db).await, ended);

    runner(&x, "x").fire(&armed[0], now_ms()).await.expect("dispose");
    assert_eq!(*storage.disposed.lock(), vec![db]);
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty());
}

/// A drop sent to a node that does not write the database arms its `dispose` marker and redirects: the head stays
/// `Hot`. The marker fires, disposes nothing, and goes. The writer's drop seals `End` and leaves one marker of its own,
/// armed after the seal; read through a forged certificate it disposes nothing and stays, and read through the checked
/// `End` it disposes the database.
#[tokio::test]
async fn a_dispose_timer_disposes_only_a_checked_end_of_a_drop() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let forged = Hooked::new(Arc::new(shared.as_writer(key(2))));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::clone(&forged) as Arc<dyn Log>)], "y", key(2));
    let runner = |node: &Node, me: &str| Runner {
        registers: registers.clone(), pool: p.clone(), me: super::rank::uncached(me), log: Arc::clone(&node.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&node.lifecycle), storage: Arc::clone(&storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    };
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });

    // The drop reaches y, which arms the marker and redirects to x: nothing is sealed.
    assert_eq!(y.lifecycle.drop_name("n").await.expect("drop at y"), Outcome::Redirect { writer: key(1) });
    let early = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(early.len(), 1, "the drop armed its marker before the decision");
    runner(&x, "x").fire(&early[0], now_ms()).await.expect("fire on Hot");
    assert!(storage.disposed.lock().is_empty(), "a Hot database is never disposed");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty(), "the marker of an unsealed drop goes");
    assert!(matches!(head(&x.log, db).await.head, Head::Hot { writer, .. } if writer == key(1)));
    assert_eq!(x.lifecycle.writing(), vec![db], "the writer still writes");

    // The drop at the writer seals End and leaves one marker, armed after the seal.
    assert_eq!(x.lifecycle.drop_name("n").await.expect("drop at x"), Outcome::Done);
    let ended = head(&x.log, db).await;
    assert!(matches!(ended.head, Head::End { basis: RootBasis::Checkpoint(_), successor: None, lost: false, .. }));
    let armed = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(armed.len(), 1, "the marker armed after the seal replaces the one before it");

    forged.forge(forged_signature);
    assert_eq!(runner(&y, "y").fire(&armed[0], now_ms()).await.unwrap_err().code, "rtdb/fence-certificate");
    assert!(storage.disposed.lock().is_empty(), "a forged End disposes nothing");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1, "the marker fires again");

    runner(&x, "x").fire(&armed[0], now_ms()).await.expect("dispose");
    assert_eq!(*storage.disposed.lock(), vec![db]);
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty());
}

/// A pool move's `End` keeps the database's id alive in the successor pool, so a `dispose` marker beside it disposes
/// nothing and goes.
#[tokio::test]
async fn a_dispose_timer_beside_a_moved_end_disposes_nothing() {
    let (registers, _, db, x, _, _, _) = moved_out_and_forged(|head| head).await;
    let a = pool("a");
    let marker = DueMarker::of_db(a.clone(), now_ms(), DueKind::Dispose, db);
    registers.arm(&marker, "x").await.expect("arm");
    let storage = Arc::new(FakeStorage::default());
    let runner = Runner {
        registers: registers.clone(), pool: a.clone(), me: super::rank::uncached("x"), log: Arc::clone(&x.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&x.lifecycle), storage: Arc::clone(&storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    };
    runner.fire(&marker, now_ms()).await.expect("fire");
    assert!(storage.disposed.lock().is_empty());
    assert!(markers(&registers, &a, db, DueKind::Dispose).await.is_empty());
}

fn runner_of(registers: &Registers, storage: &Arc<FakeStorage>, pool: &Pool, node: &Node, me: &str) -> Runner {
    Runner {
        registers: registers.clone(), pool: pool.clone(), me: super::rank::uncached(me), log: Arc::clone(&node.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&node.lifecycle), storage: Arc::clone(storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    }
}

/// Fires every `dispose` marker of `db`, once each.
async fn fire_disposals(registers: &Registers, runner: &Runner, pool: &Pool, db: Db) {
    for marker in markers(registers, pool, db, DueKind::Dispose).await {
        runner.fire(&marker, now_ms()).await.expect("dispose");
    }
}

/// A create abandoned before its name bound: the `unbound` timer ends the head and arms its disposal marker, and the
/// database is disposed. If that marker is lost, a sweep reading the `End` arms it again.
#[tokio::test]
async fn an_unbound_end_is_disposed_and_the_sweep_rearms_a_lost_disposal_marker() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let runner = runner_of(&registers, &storage, &p, &x, "x");
    let db = Db(uuid::Uuid::new_v4());
    x.log.create(db_id(db), Bytes::from_static(b"empty")).await.expect("head");
    assert_eq!(x.lifecycle.end_unbound(db, None).await.expect("end unbound"), Outcome::Gone);
    assert!(matches!(head(&x.log, db).await.head, Head::End { successor: None, lost: false, .. }));
    let armed = markers(&registers, &p, db, DueKind::Dispose).await;
    assert_eq!(armed.len(), 1, "the unbound End armed its disposal marker");

    // The marker is lost; a sweep reading the End arms it again, and it disposes.
    registers.clear(&armed[0]).await.expect("lose the marker");
    let sweep = DueMarker::of_db(p.clone(), now_ms(), DueKind::Sweep, db);
    registers.arm(&sweep, "x").await.expect("arm");
    runner.fire(&sweep, now_ms()).await.expect("sweep");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1, "the sweep armed the disposal marker");
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
}

/// A drop that sealed `End` and crashed before its disposal marker, after a runner cleared the marker armed before the
/// seal: no `dispose` marker is left. The `awake` timer the wake left, or a sweep, reads the `End` and arms it again.
#[tokio::test]
async fn a_drop_that_crashed_between_its_seal_and_its_marker_is_disposed_through_the_backstop() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let runner = runner_of(&registers, &storage, &p, &x, "x");
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    // The drop's seal, with no marker after it (the one before it was cleared by a runner that read Hot).
    let current = head(&x.log, db).await;
    x.log.seal(db_id(db), current.version, Next::End { root: Some(root_at(Lsn(0))), successor: None, lost: false, evidence: None, durable: None }).await.expect("seal");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty());

    let awake = markers(&registers, &p, db, DueKind::Awake).await;
    assert!(!awake.is_empty(), "the wake left its awake timer");
    runner.fire(&awake[0], now_ms()).await.expect("awake");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1, "the awake timer armed the disposal marker");
    // A sweep arms the same create-only marker: still one.
    let sweep = DueMarker::of_db(p.clone(), now_ms(), DueKind::Sweep, db);
    registers.arm(&sweep, "x").await.expect("arm");
    runner.fire(&sweep, now_ms()).await.expect("sweep");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1);
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
}

/// A parked database's drop that sealed `End` and crashed before its disposal marker, after a runner cleared the
/// marker armed before the seal, and was never retried: the `awake` marker the drop armed before its seal reads the
/// `End` and arms the disposal marker, and the database is disposed.
#[tokio::test]
async fn a_cold_drop_that_crashed_after_its_seal_is_disposed_through_its_awake_backstop() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let runner = runner_of(&registers, &storage, &p, &x, "x");
    let db = created(&x, "n").await;
    assert!(markers(&registers, &p, db, DueKind::Awake).await.is_empty(), "a parked database has no awake marker");
    assert_eq!(x.lifecycle.end(db).await.expect("end"), Outcome::Done);
    assert!(matches!(head(&x.log, db).await.head, Head::End { successor: None, lost: false, .. }));
    // The crash: no disposal marker survives the seal.
    for marker in markers(&registers, &p, db, DueKind::Dispose).await {
        registers.clear(&marker).await.expect("lose the marker");
    }
    let backstop = markers(&registers, &p, db, DueKind::Awake).await;
    assert_eq!(backstop.len(), 1, "the drop armed an awake backstop before its seal");
    runner.fire(&backstop[0], backstop[0].at).await.expect("backstop");
    assert_eq!(markers(&registers, &p, db, DueKind::Dispose).await.len(), 1, "the backstop armed the disposal marker");
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
}

/// An `awake` marker on a parked head settles without waking it: what the Cold drop's backstop does when the drop
/// never sealed.
#[tokio::test]
async fn an_awake_marker_on_a_cold_head_settles_without_waking_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let runner = runner_of(&registers, &storage, &p, &x, "x");
    let db = created(&x, "n").await;
    let parked = head(&x.log, db).await;
    let marker = super::timers::awake_marker(&p, db, now_ms(), Duration::from_secs(300));
    registers.arm(&marker, "x").await.expect("arm");
    runner.fire(&marker, marker.at).await.expect("fire");
    assert_eq!(head(&x.log, db).await, parked, "nothing woke it");
    assert!(x.lifecycle.writing().is_empty());
    assert!(markers(&registers, &p, db, DueKind::Awake).await.is_empty(), "the marker settled");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty());
}

/// A pin expiry judged on a fresh keeper witness (IDEAL §0): re-armed at the gap until its `lo` passes the expiry, then
/// one collection pass, on a `Cold` or a `Hot` head, never waking or writing.
#[tokio::test]
async fn a_pin_expiry_collects_by_witnessed_time_without_waking_or_writing() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let runner = runner_of(&registers, &storage, &p, &x, "x");
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    assert!(matches!(parked.head, Head::Cold { basis: RootBasis::Checkpoint(_), .. }), "parked on its checkpoint");
    let expires: Millis = 1_000_000;
    let expiry = DueMarker::of_db(p.clone(), expires, DueKind::PinExpiry, db);
    registers.arm(&expiry, "x").await.expect("arm");

    // The keepers' clocks stand 100 ms short of the expiry, whatever this node's clock says.
    shared.set_time((expires - 100) * 1_000);
    runner.fire(&expiry, expires + 60_000).await.expect("a pin not yet expired by witnessed time");
    assert!(storage.collected.lock().is_empty(), "nothing is collected before the witness passes the expiry");
    let later = markers(&registers, &p, db, DueKind::PinExpiry).await;
    assert_eq!(later.len(), 1, "re-armed once");
    assert_eq!(later[0].at, expires + 60_000 + 101, "at the witness's gap to the expiry");

    // One keeper's clock lags: the witness's `lo` is its, still short of the expiry, though the others are past it.
    shared.set_time((expires + 1) * 1_000);
    shared.skew(rtdb_logkeeper::log::KeeperId(1), -2_000);
    runner.fire(&later[0], later[0].at).await.expect("a lagging keeper holds the pin");
    assert!(storage.collected.lock().is_empty(), "judged on the witness's lo, not its hi");
    let again = markers(&registers, &p, db, DueKind::PinExpiry).await;
    assert_eq!(again.len(), 1, "re-armed again");
    assert_eq!(registers.marker_name(&again[0]).await.expect("name").as_deref(), Some("expires:1000000"), "the expiry rides along");

    shared.skew(rtdb_logkeeper::log::KeeperId(1), 0);
    runner.fire(&again[0], again[0].at).await.expect("pin expiry");
    assert_eq!(*storage.collected.lock(), vec![db], "one collection pass, which may take the pinned root");
    assert_eq!(head(&x.log, db).await, parked, "nothing woke it or wrote to its head");
    assert!(x.lifecycle.writing().is_empty(), "no writer opened");
    assert!(markers(&registers, &p, db, DueKind::PinExpiry).await.is_empty(), "the marker settled and nothing re-armed it");

    // A `Hot` head is judged the same way: one collection pass, and its writer and head are left alone.
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let awake = head(&x.log, db).await;
    let hot = DueMarker::of_db(p.clone(), expires, DueKind::PinExpiry, db);
    registers.arm(&hot, "x").await.expect("arm");
    runner.fire(&hot, expires).await.expect("pin expiry on a Hot head");
    assert_eq!(*storage.collected.lock(), vec![db, db]);
    assert_eq!(head(&x.log, db).await, awake, "nothing sealed");
    assert!(markers(&registers, &p, db, DueKind::PinExpiry).await.is_empty());

    // A witness the keepers cannot give leaves the marker for the next pass.
    let failing = Arc::new(rtdb_logkeeper::log::memory::FaultLog::new(Arc::new(shared.as_writer(key(1)))));
    failing.inject(rtdb_logkeeper::log::memory::LogCall::Witness, LogError::Unavailable);
    let blind = Runner { log: failing as Arc<dyn Log>, ..runner_of(&registers, &storage, &p, &x, "x") };
    registers.arm(&hot, "x").await.expect("arm");
    assert!(blind.fire(&hot, expires).await.is_err(), "no witness, no judgement");
    assert_eq!(markers(&registers, &p, db, DueKind::PinExpiry).await.len(), 1, "the marker stays");
    assert_eq!(storage.collected.lock().len(), 2, "nothing more collected");
}

/// A dropped database storage already tombstoned: a sweep reading its `End` arms nothing.
#[tokio::test]
async fn a_sweep_beside_a_disposed_drop_arms_nothing() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let runner = runner_of(&registers, &storage, &p, &x, "x");
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.drop_name("n").await.expect("drop"), Outcome::Done);
    fire_disposals(&registers, &runner, &p, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty());

    let sweep = DueMarker::of_db(p.clone(), now_ms(), DueKind::Sweep, db);
    registers.arm(&sweep, "x").await.expect("arm");
    runner.fire(&sweep, now_ms()).await.expect("sweep");
    assert!(markers(&registers, &p, db, DueKind::Dispose).await.is_empty(), "a disposed database gets no new marker");
    assert!(markers(&registers, &p, db, DueKind::Sweep).await.is_empty(), "the sweep settled");
}

// -------------------------------------------------------------------------------------------------
// Gate 5: a stale ring gives a redirect

#[tokio::test]
async fn a_request_sent_by_a_stale_ring_is_redirected_to_the_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    advertise(&registers, &p, "x", key(1)).await;
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.route_new("n", &p, Tier::Standard).await.expect("route");
    let db = created(&x, "n").await;
    let edge = Edge::new(registers.clone(), Cell::new("c"), Duration::from_secs(60), None);
    // The edge caches a ring in which only x exists.
    let resolved = edge.resolve("n").await.expect("resolve");
    assert_eq!(resolved.candidates.iter().map(|candidate| candidate.key.node.as_str()).collect::<Vec<_>>(), vec!["x"]);
    // y joins and becomes the writer; the cached ring does not know it.
    advertise(&registers, &p, "y", key(2)).await;
    assert_eq!(y.lifecycle.wake(db, false).await.expect("y wakes"), Outcome::Writing { db });
    // The request goes to x, which re-reads the head and redirects; the edge maps the key to y's address.
    let answer = x.lifecycle.wake(db, false).await.expect("x answers");
    assert_eq!(answer, Outcome::Redirect { writer: key(2) });
    let EdgeNext::To(writer) = edge.follow("n", &p, db, &answer).await.expect("follow") else { panic!("no redirect") };
    assert_eq!(writer.key.node.as_str(), "y");
    assert_eq!(writer.record.addr, "y:7000");
    assert_eq!(edge.ring(&p, db).await.expect("ring")[0].key.node.as_str(), "y", "the cache now leads with the writer");
    assert!(x.lifecycle.writing().is_empty());
}

// -------------------------------------------------------------------------------------------------
// Declared loss

fn evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2], terminated: vec!["i-0abc".into(), "i-0def".into()],
        statement: "both instances terminated in the console".into(), confirmed: true,
    }
}

#[tokio::test]
async fn a_declared_loss_needs_confirmed_termination() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let o = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(3))) as Arc<dyn Log>)], "o", key(3));
    let refused = o.lifecycle.declare_lost("n", &LossEvidence { confirmed: false, ..evidence() }).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/loss-unconfirmed");
    let one_keeper = o.lifecycle.declare_lost("n", &LossEvidence { keepers: vec![1, 1], ..evidence() }).await.unwrap_err();
    assert_eq!(one_keeper.code, "rtdb.multi/loss-unconfirmed", "two distinct keepers are named");
    assert_eq!(refused.code, "rtdb.multi/loss-unconfirmed");
}

/// A declaration Logkeeper refused leaves its successor `D′` forked while `D` stays `Hot`: no lost `End` names `D′`, so
/// it is refused service. A declaration that seals `End{successor: D″, lost}` and moves the name lets `D″` serve.
#[tokio::test]
async fn a_loss_successor_serves_only_once_its_parents_lost_end_names_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(3))) as Arc<dyn Log>)], "o", key(3));
    let db = created(&x, "n").await;
    // Flushed once: its newest checkpoint, the parked root a later wake continues, is what survives the loss.
    let durable = parked_checkpoint(&x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let before = head(&o.log, db).await;
    let Head::Hot { genesis, .. } = &before.head else { panic!("awake") };
    // The keepers holding the segment are gone; the operator terminated them.
    shared.silence(key(1));
    shared.lose_quorum(genesis.id());
    let evidence = || LossEvidence { keepers: genesis.members[..2].iter().map(|member| member.keeper.0).collect(), ..evidence() };

    let orphan = Db(uuid::Uuid::new_v4());
    let point = storage.loss_successor_root(db, DurablePoint::Checkpoint(Box::new(durable.clone())), orphan).await.expect("successor root");
    o.log.create(db_id(orphan), point.fork_root).await.expect("create");
    assert_eq!(head(&o.log, db).await, before, "the refused declaration sealed nothing");
    assert_eq!(o.lifecycle.wake(orphan, false).await.unwrap_err().code, LOSS_UNDECLARED);
    assert_eq!(registers.name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db));

    let (Outcome::Created { db: successor }, surviving) = o.lifecycle.declare_lost_surviving("n", &evidence()).await.expect("declare") else {
        panic!("no successor")
    };
    assert_eq!(surviving, Some(ROOT_CUT), "the prefix D and D′ share is D′'s root's cut");
    let Head::End { successor: Some((_, named)), lost: true, .. } = head(&o.log, db).await.head else { panic!("D did not end lost") };
    assert_eq!(named, db_id(successor), "the head records the successor link");
    let Head::Cold { basis: RootBasis::Fork { parent, cap }, through, .. } = head(&o.log, successor).await.head else {
        panic!("D′ is adopted on a `RootBasis::Fork`")
    };
    let Predecessor::Checkpoint(continued) = &genesis.predecessor else { panic!("D was woken from its parked checkpoint") };
    assert_eq!(*parent, durable, "D′ forks from D's newest checkpoint");
    assert_eq!(**continued, durable, "the one D's awake head continues");
    assert_eq!((cap, through), (durable.through, durable.through));
    assert_eq!(registers.name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(successor));
    // The lost head carries the minority's certificate, which every reader accepts for a declared loss: it answers
    // Gone (the name binds the successor), not Elsewhere in its own pool.
    assert_eq!(o.lifecycle.wake(db, false).await.expect("the lost head reads back"), Outcome::Gone);
    assert_eq!(o.lifecycle.wake(successor, false).await.expect("serves"), Outcome::Writing { db: successor });
    assert_eq!(o.lifecycle.wake(orphan, false).await.unwrap_err().code, LOSS_UNDECLARED, "the End names another successor");
}

/// The newest revision of `db`'s lineage manifest in the storage double's objects, as storage frames it: one format
/// byte, then JSON.
async fn lineage_manifest(objects: &rtdb_storage::MemoryStore, db: Db) -> serde_json::Value {
    use rtdb_storage::ObjectStore;
    let prefix = rtdb_storage::ObjectKey::new(format!("lineage/{}", db.0.simple())).unwrap();
    let newest = objects.list(Some(&prefix)).await.unwrap().into_iter().map(|object| object.key).max_by(|a, b| a.as_str().cmp(b.as_str()))
        .expect("a lineage manifest");
    serde_json::from_slice(&objects.get_fresh(&newest).await.unwrap()[1..]).expect("a lineage manifest body")
}

/// `db`, awake on `x` and never flushed, whose segment's keepers the operator terminated: declared lost from `o`.
async fn lose_unflushed(shared: &MemoryLog, x: &Node, o: &Node, name: &str, db: Db) -> Db {
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&o.log, db).await.head else { panic!("awake") };
    assert!(matches!(genesis.predecessor, Predecessor::Empty | Predecessor::Root { .. }), "woken from its birth, never flushed");
    shared.silence(key(1));
    shared.lose_quorum(genesis.id());
    let evidence = LossEvidence { keepers: genesis.members[..2].iter().map(|member| member.keeper.0).collect(), ..evidence() };
    let Outcome::Created { db: successor } = o.lifecycle.declare_lost(name, &evidence).await.expect("declare") else { panic!("no successor") };
    successor
}

/// A database created and lost before any flush: what survives is its birth, `Empty`. The keepers record the loss as
/// `Lost{durable: Empty}` from `End{durable: None}`, the successor is created empty in the lost database's family, and
/// the name binds it, which serves.
#[tokio::test]
async fn a_never_flushed_created_databases_loss_creates_an_empty_successor() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(3))) as Arc<dyn Log>)], "o", key(3));
    let db = created(&x, "n").await;
    let successor = lose_unflushed(&shared, &x, &o, "n", db).await;

    let ended = head(&o.log, db).await.head;
    assert!(matches!(&ended, Head::End { basis: RootBasis::Lost { durable: DurablePoint::Empty, .. }, end: Lsn(0), lost: true,
        successor: Some((_, named)), .. } if *named == db_id(successor)), "lost on its empty birth, naming the successor: {ended:?}");
    assert!(matches!(head(&o.log, successor).await.head, Head::Cold { basis: RootBasis::Empty, through: Lsn(0), .. }), "created empty");
    assert_eq!(registers.name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(successor));
    assert_eq!(rtdb_db::lineage_of(storage.objects.as_ref(), successor.0).await.expect("family"), db.0, "it joins the lost database's family");
    assert_eq!(o.lifecycle.wake(successor, false).await.expect("serves"), Outcome::Writing { db: successor });
}

/// A fork child lost before any flush of its own: what survives is its birth, `Fork{parent, cap}`. The keepers record
/// `Lost{durable: Fork}`; the successor adopts that same basis, the fork edge to it is in the parent's lineage manifest,
/// and it joins the parent's family; the name binds it.
#[tokio::test]
async fn a_never_flushed_fork_childs_loss_adopts_its_fork_root_basis_with_the_parents_edge() {
    let (registers, storage, o, parent, child, born, successor) = lost_fork_child().await;
    let p = pool("p");
    let ended = head(&o.log, child).await.head;
    let Head::End { basis: RootBasis::Lost { durable: DurablePoint::Fork { parent: from, cap }, .. }, lost: true, successor: Some((_, named)), .. } = &ended
    else { panic!("lost on its fork birth: {ended:?}") };
    assert_eq!(RootBasis::Fork { parent: from.clone(), cap: *cap }, born, "the durable point is the child's birth basis");
    assert_eq!(*named, db_id(successor));
    let Head::Cold { basis, .. } = head(&o.log, successor).await.head else { panic!("the successor is born parked") };
    assert_eq!(basis, born, "the successor adopts the lost child's `RootBasis::Fork`");
    assert_eq!(registers.name(&p, "c").await.expect("name").and_then(|name| name.value.serving()), Some(successor));
    assert!(lineage_manifest(&storage.objects, parent).await["edges"].get(successor.to_string()).is_some(),
        "the fork edge to the successor is in the parent's lineage manifest");
    assert_eq!(rtdb_db::lineage_of(storage.objects.as_ref(), successor.0).await.expect("family"), parent.0, "it joins the parent's family");
}

/// The successor of a never-flushed fork child serves once the child's lost `End` names it.
#[tokio::test]
async fn a_never_flushed_fork_childs_loss_successor_serves() {
    let (_, _, o, _, _, _, successor) = lost_fork_child().await;
    assert_eq!(o.lifecycle.wake(successor, false).await.expect("serves"), Outcome::Writing { db: successor });
}

/// The fork edge to a never-flushed fork child's successor is named as every other fork edge is, by the child's
/// `Db` name, so `Storage::close_fork_edge(parent, successor)` (its `fork_edge` timer) closes it.
#[tokio::test]
async fn a_never_flushed_fork_childs_loss_successor_edge_is_named_as_close_fork_edge_closes_it() {
    let (_, storage, _, parent, _, _, successor) = lost_fork_child().await;
    assert!(lineage_manifest(&storage.objects, parent).await["edges"].get(successor.to_string()).is_some());
}

/// A parent parked on a root of its own, its fork child `c`, and that child lost before any flush of its own: the
/// registers, the storage double, the declaring node, the parent, the child, the child's birth basis and the successor.
async fn lost_fork_child() -> (Registers, Arc<FakeStorage>, Node, Db, Db, RootBasis, Db) {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(3))) as Arc<dyn Log>)], "o", key(3));
    let parent = created(&x, "n").await;
    parked_checkpoint(&x, parent).await;
    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_db::MAX_HISTORY_WINDOW })
        .await.expect("fork") else { panic!("no child") };
    let Head::Cold { basis: born, .. } = head(&x.log, child).await.head else { panic!("a fork child is born parked") };
    let successor = lose_unflushed(&shared, &x, &o, "c", child).await;
    (registers, storage, o, parent, child, born, successor)
}

/// A declaration whose keepers' quorum still answers: the writer died, but the keepers did not. Logkeeper refuses the
/// lost seal `NotLost` and writes nothing; the declaration answers not-lost, disposes of the `D′` it made, keeps the
/// name on `D`, and fails `D` over to the declaring node. A retry finds `D` failed over and makes no second `D′`.
#[tokio::test]
async fn a_declared_loss_with_a_reachable_quorum_fails_over_and_disposes_of_its_successor() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(3))) as Arc<dyn Log>)], "o", key(3));
    let runner = runner_of(&registers, &storage, &p, &o, "o");
    let db = created(&x, "n").await;
    parked_checkpoint(&x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&o.log, db).await.head else { panic!("awake") };
    // The writer died; the operator wrongly believes the keepers did too.
    shared.silence(key(1));
    let evidence = || LossEvidence { keepers: genesis.members[..2].iter().map(|member| member.keeper.0).collect(), ..evidence() };

    let refused = o.lifecycle.declare_lost("n", &evidence()).await.unwrap_err();
    assert_eq!(refused.code, NOT_LOST);
    let after = head(&o.log, db).await;
    let Head::Hot { writer, genesis: next, .. } = &after.head else { panic!("D is not served: {:?}", after.head) };
    assert_eq!(*writer, key(3), "D failed over to the declaring node");
    assert!(matches!(&next.predecessor, Predecessor::Segment { id, .. } if *id == genesis.id()), "sealed onward from the fenced segment");
    assert_eq!(o.lifecycle.writing(), vec![db], "served at the same id");
    assert_eq!(registers.name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db), "the name still binds D");

    let successors = storage.successors.lock().clone();
    assert_eq!(successors.len(), 1, "one D′ was made before the seal");
    let orphan = successors[0];
    assert!(matches!(head(&o.log, orphan).await.head, Head::End { successor: None, lost: false, .. }), "D′ was ended");
    assert!(markers(&registers, &p, orphan, DueKind::Fork).await.is_empty(), "its fork timer settled");
    assert_eq!(markers(&registers, &p, orphan, DueKind::Dispose).await.len(), 1, "D′ carries its disposal marker");
    fire_disposals(&registers, &runner, &p, orphan).await;
    assert_eq!(*storage.disposed.lock(), vec![orphan], "no D′ is left undisposed");

    // The retry: D is Hot on a segment sealed onward by a quorum from the one the evidence names.
    let retried = o.lifecycle.declare_lost("n", &evidence()).await.unwrap_err();
    assert_eq!(retried.code, NOT_LOST);
    assert_eq!(storage.successors.lock().len(), 1, "the retry made no second D′");
    assert_eq!(head(&o.log, db).await, after, "the retry sealed nothing");
    assert_eq!(registers.name(&p, "n").await.expect("name").and_then(|name| name.value.serving()), Some(db));

    // Parked since: still not lost, and still no D′.
    assert_eq!(o.lifecycle.park(db).await.expect("park"), Outcome::Done);
    assert_eq!(o.lifecycle.declare_lost("n", &evidence()).await.unwrap_err().code, NOT_LOST);
    assert_eq!(storage.successors.lock().len(), 1);
}

// -------------------------------------------------------------------------------------------------
// Root retirement

#[tokio::test]
async fn a_collect_timer_collects_its_database_without_waking_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    x.lifecycle.park(db).await.expect("park");
    let parked = head(&x.log, db).await;
    let at = now_ms();
    super::timers::arm_owed(&registers, &p, db, &[Owed { kind: DueKind::Collect, at }], "x").await.expect("arm");

    let runner = Runner {
        registers: registers.clone(), pool: p.clone(), me: super::rank::uncached("x"), log: Arc::clone(&x.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&x.lifecycle), storage: Arc::clone(&storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    };
    let armed = markers(&registers, &p, db, DueKind::Collect).await;
    runner.pass_prefix(armed[0].prefix(), armed[0].at).await.expect("pass");

    assert_eq!(*storage.collected.lock(), vec![db]);
    assert_eq!(head(&x.log, db).await.version, parked.version, "the database stayed parked");
    assert!(markers(&registers, &p, db, DueKind::Collect).await.is_empty());
}

// -------------------------------------------------------------------------------------------------
// Abandoned fork edges

#[tokio::test]
async fn a_fork_whose_edge_close_failed_has_it_closed_by_its_fork_edge_timer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let parent = created(&x, "n").await;
    // Parked on a root of its own: a database forks once it has one.
    parked_checkpoint(&x, parent).await;

    storage.refuse_close.store(true, Ordering::SeqCst);
    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_db::MAX_HISTORY_WINDOW }).await.expect("fork") else { panic!("no child") };
    assert!(storage.closed_edges.lock().is_empty());
    let armed = markers(&registers, &p, child, DueKind::ForkEdge).await;
    assert_eq!(armed.len(), 1, "the edge's timer stays armed while the edge is open");

    storage.refuse_close.store(false, Ordering::SeqCst);
    let runner = Runner {
        registers: registers.clone(), pool: p.clone(), me: super::rank::uncached("x"), log: Arc::clone(&x.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&x.lifecycle), storage: Arc::clone(&storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    };
    runner.pass_prefix(armed[0].prefix(), armed[0].at).await.expect("pass");
    assert_eq!(*storage.closed_edges.lock(), vec![(parent, child)], "the timer closes the edge");
    assert!(matches!(head(&x.log, parent).await.head, Head::Cold { .. }), "closing the edge left the parent parked");
    assert!(x.lifecycle.writing().is_empty(), "nothing woke the parent");
    assert!(markers(&registers, &p, child, DueKind::ForkEdge).await.is_empty());
}

#[tokio::test]
async fn an_awake_parent_forks_without_parking_and_its_child_names_the_checkpoint_the_parent_flushed() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let parent = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(parent, false).await.expect("wake"), Outcome::Writing { db: parent });
    let awake = head(&x.log, parent).await;
    let Head::Hot { genesis, .. } = &awake.head else { panic!("awake") };

    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_db::MAX_HISTORY_WINDOW }).await.expect("fork") else { panic!("no child") };
    assert_eq!(head(&x.log, parent).await, awake, "the parent kept its segment: nothing parked it");
    assert_eq!(x.lifecycle.writing(), vec![parent]);
    let born = head(&x.log, child).await;
    let Head::Cold { basis: RootBasis::Fork { parent: named, cap }, through: cut, .. } = &born.head else { panic!("on a `RootBasis::Fork`") };
    assert_eq!(named.db.db.0, parent.0.as_u128());
    let CheckpointEvidence::Committed { genesis: flushed, .. } = &named.evidence else { panic!("a flush's checkpoint") };
    assert_eq!(flushed.id(), genesis.id(), "cut by the parent's own writer on the segment it keeps writing");
    assert_eq!(*cap, named.through);
    assert_eq!(cut, cap, "the child's log continues from that checkpoint");
    assert_eq!(born.version, HeadVersion(1));
}

#[tokio::test]
async fn a_fork_that_closes_its_own_edge_clears_its_fork_edge_timer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let parent = created(&x, "n").await;
    // Parked on a root of its own: a database forks once it has one.
    parked_checkpoint(&x, parent).await;

    let Outcome::Created { db: child } = x.lifecycle.fork("n", "c", None, ChildWindow { asked: None, cap: rtdb_db::MAX_HISTORY_WINDOW }).await.expect("fork") else { panic!("no child") };
    assert_eq!(*storage.closed_edges.lock(), vec![(parent, child)]);
    assert!(markers(&registers, &p, child, DueKind::ForkEdge).await.is_empty());
}

// -------------------------------------------------------------------------------------------------
// History window (O7)

/// Setting the window and reading restore points run on the writer: a parked database wakes on the node asked, a
/// second node redirects to it, and a window past 35 days refuses before anything is touched.
#[tokio::test]
async fn history_window_and_restore_points_run_on_the_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    let day = Duration::from_secs(86_400);
    assert_eq!(x.lifecycle.set_history_window("n", day).await.expect("set"), Outcome::Done);
    assert_eq!(x.lifecycle.writing(), vec![db], "the parked database woke on x");
    assert_eq!(y.lifecycle.set_history_window("n", day).await.expect("set on y"), Outcome::Redirect { writer: key(1) });
    let (outcome, points) = x.lifecycle.restore_points("n").await.expect("restore points");
    assert_eq!(outcome, Outcome::Done);
    assert_eq!(points.expect("points").readable_floor.history_window_secs, 86_400);
    let (outcome, points) = y.lifecycle.restore_points("n").await.expect("restore points on y");
    assert_eq!((outcome, points), (Outcome::Redirect { writer: key(1) }, None));
    let refused = x.lifecycle.set_history_window("n", rtdb_db::MAX_HISTORY_WINDOW + Duration::from_secs(1)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/history-window");
    assert_eq!(*storage.window.lock(), day);
}

// -------------------------------------------------------------------------------------------------
// The writer tick's witness beacon (storage round 9)

/// An idle writer whose newest append's keeper witness is pending beacons once it has waited β, and not before; a
/// tick that runs every β (`agent::watch::writer_tick`) so beacons within β of the witness coming due.
#[tokio::test(start_paused = true)]
async fn an_idle_writer_with_a_pending_witness_beacons_within_beta() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let beta = Duration::from_millis(500);
    assert_eq!(x.lifecycle.witness_beacons(beta).await, 0, "nothing is pending");
    let since = tokio::time::Instant::now();
    *storage.witness.pending_since.lock() = Some(since);
    tokio::time::sleep(beta / 2).await;
    assert_eq!(x.lifecycle.witness_beacons(beta).await, 0, "the witness has not waited beta yet");
    // The writer tick, every beta: the beacon lands by the first tick at or past beta.
    let mut ticks = 0;
    while storage.witness.beacons.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(beta / 2).await;
        x.lifecycle.witness_beacons(beta).await;
        ticks += 1;
        assert!(ticks < 10, "no beacon");
    }
    assert!(since.elapsed() <= 2 * beta, "beaconed within beta of the witness coming due");
    assert!(storage.witness.pending_since.lock().is_none(), "the beacon folded the witness");
    assert_eq!(x.lifecycle.witness_beacons(beta).await, 0, "nothing more is pending");
}

// -------------------------------------------------------------------------------------------------
// The tier on the route (O7)

const DAY: Duration = Duration::from_secs(86_400);

/// A `free` create is born keeping 1 day, with no second step; a create asking 2 days is refused and nothing exists;
/// the node refuses a wider window at set and at fork too.
#[tokio::test]
async fn a_free_database_is_born_at_one_day_and_the_node_refuses_more() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let log: Arc<dyn Log> = Arc::new(MemoryLog::default().as_writer(key(1)));
    let x = node(&registers, &storage, vec![(p.clone(), Arc::clone(&log))], "x", key(1));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.route_new("n", &p, Tier::Free).await.expect("route");
    assert_eq!(x.lifecycle.tier("n").await.expect("tier"), Tier::Free);
    let Outcome::Created { db } = x.lifecycle.create_windowed("n", None).await.expect("create") else { panic!("not created") };
    assert_eq!(storage.born.lock().get(&db), Some(&DAY), "a free create is born at 1 d");
    assert!(x.lifecycle.writing().is_empty(), "nothing woke to set the window after the create");
    assert!(matches!(head(&log, db).await.head, Head::Cold { .. }), "the new database is still cold");
    // The control process checks too, but the node re-reads the route and refuses on its own.
    let refused = x.lifecycle.set_history_window("n", 2 * DAY).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/history-window");

    control.route_new("m", &p, Tier::Free).await.expect("route");
    let before = storage.born.lock().len();
    assert_eq!(x.lifecycle.create_windowed("m", Some(2 * DAY)).await.unwrap_err().code, "rtdb.multi/history-window");
    assert!(registers.name(&p, "m").await.expect("name").is_none(), "no name");
    assert_eq!(storage.born.lock().len(), before, "no root was written: nothing exists");

    control.route_new("c", &p, Tier::Free).await.expect("route");
    assert_eq!(x.lifecycle.fork_windowed("n", "c", None, Some(2 * DAY)).await.unwrap_err().code, "rtdb.multi/history-window");
    assert!(registers.name(&p, "c").await.expect("name").is_none());
    assert_eq!(storage.born.lock().len(), before, "the refused fork wrote no root");
}

/// A fork with no window is born keeping the parent's, capped by the child's tier: a `standard` child of a 3 d parent
/// keeps 3 d, a `free` one 1 d. Neither wakes anything to narrow it afterwards.
#[tokio::test]
async fn a_fork_inherits_the_parents_window_capped_by_the_childs_tier() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.route_new("n", &p, Tier::Standard).await.expect("route");
    let Outcome::Created { db: parent } = x.lifecycle.create_windowed("n", Some(3 * DAY)).await.expect("create") else { panic!("not created") };
    assert_eq!(storage.born.lock().get(&parent), Some(&(3 * DAY)));
    parked_checkpoint(&x, parent).await;

    control.route_new("s", &p, Tier::Standard).await.expect("route");
    let Outcome::Created { db: standard } = x.lifecycle.fork_windowed("n", "s", None, None).await.expect("fork") else { panic!("no child") };
    assert_eq!(storage.born.lock().get(&standard), Some(&(3 * DAY)), "a standard child keeps the parent's window");

    control.route_new("f", &p, Tier::Free).await.expect("route");
    let Outcome::Created { db: free } = x.lifecycle.fork_windowed("n", "f", None, None).await.expect("fork") else { panic!("no child") };
    assert_eq!(storage.born.lock().get(&free), Some(&DAY), "a free child is born at its tier's cap");
    assert!(x.lifecycle.writing().is_empty(), "no child woke for a second step");

    control.route_new("k", &p, Tier::Free).await.expect("route");
    let Outcome::Created { db: asked } = x.lifecycle.fork_windowed("n", "k", None, Some(DAY / 2)).await.expect("fork") else { panic!("no child") };
    assert_eq!(storage.born.lock().get(&asked), Some(&(DAY / 2)), "an asked window within the cap is the child's");
}

/// `set_tier`: a downgrade rewrites the route and then narrows a 7 d window to the 1 d cap; an upgrade rewrites only
/// the route, after which 35 d is allowed.
#[tokio::test]
async fn a_downgrade_narrows_the_window_and_an_upgrade_allows_35_days() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    control.route_new("n", &p, Tier::Standard).await.expect("route");
    created(&x, "n").await;
    assert_eq!(x.lifecycle.set_history_window("n", 7 * DAY).await.expect("set"), Outcome::Done);

    assert_eq!(control.set_tier("n", Tier::Free, x.lifecycle.as_ref()).await.expect("downgrade"), Outcome::Done);
    let route = registers.route(&Cell::new("c"), "n").await.expect("route").expect("routed").value;
    assert_eq!((route.pool, route.tier), (p.clone(), Tier::Free));
    assert_eq!(*storage.window.lock(), DAY, "the 7 d window was narrowed to the free cap");
    // A repeat finds nothing left to do.
    assert_eq!(control.set_tier("n", Tier::Free, x.lifecycle.as_ref()).await.expect("repeat"), Outcome::Done);

    assert_eq!(control.set_tier("n", Tier::Standard, x.lifecycle.as_ref()).await.expect("upgrade"), Outcome::Done);
    assert_eq!(*storage.window.lock(), DAY, "an upgrade leaves the window until it is set");
    assert_eq!(x.lifecycle.set_history_window("n", rtdb_db::MAX_HISTORY_WINDOW).await.expect("35 d"), Outcome::Done);
    assert_eq!(*storage.window.lock(), rtdb_db::MAX_HISTORY_WINDOW);
}

/// A route written before the tier existed reads as `standard`, and a repair or move keeps the tier it has.
#[tokio::test]
async fn an_old_route_reads_as_standard_and_route_writes_keep_the_tier() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let old = Registers::route_key(&Cell::new("c"), "old").expect("key");
    registers.store().put(&old, br#"{"format":1,"value":{"pool":"p"}}"#.to_vec(), Expect::Absent).await.expect("old route");
    assert_eq!(x.lifecycle.tier("old").await.expect("tier"), Tier::Standard);
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    assert_eq!(control.route_record("old").await.expect("route").value.tier, Tier::Standard);

    control.route_new("n", &p, Tier::Free).await.expect("route");
    created(&x, "n").await;
    assert_eq!(control.route_new("n", &p, Tier::Standard).await.unwrap_err().code, "rtdb/name-taken", "a bound name keeps its tier");
    control.route_to("n", &p).await.expect("repair");
    assert_eq!(x.lifecycle.tier("n").await.expect("tier"), Tier::Free);
}

// -------------------------------------------------------------------------------------------------
// The r4 writer seam: segment timers, self-seal, planned move, loss service

fn runner(registers: &Registers, pool: &Pool, me: &str, node: &Node, storage: &Arc<FakeStorage>) -> Runner {
    Runner {
        registers: registers.clone(), pool: pool.clone(), me: super::rank::uncached(me), log: Arc::clone(&node.log),
        requests: Arc::new(LocalRequests { lifecycle: Arc::clone(&node.lifecycle), storage: Arc::clone(storage) as Arc<dyn Storage> }),
        awake: Duration::from_secs(300), batch: 100,
    }
}

/// y tries to fail x over while x is alive: the keepers refuse the fence and y redirects, but the `orphan` timer it
/// armed before its CAS stays, carrying x's segment's members. x then dies. The timer fences the segment through the
/// log (addressed by the genesis its members return), finds the head still naming it, and fails the database over.
#[tokio::test]
async fn an_orphan_timer_fences_a_silent_writers_segment_and_fails_it_over() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&y.log, db).await.head else { panic!("awake") };
    let segment = SegmentRef::new(genesis.clone());

    assert_eq!(y.lifecycle.wake(db, true).await.expect("y"), Outcome::Redirect { writer: key(1) }, "x is alive");
    let orphans: Vec<DueMarker> = registers.markers_of(&p, &format!("{:032x}", segment.id.0)).await.expect("markers")
        .into_iter().filter(|marker| marker.kind == DueKind::Orphan).collect();
    assert_eq!(orphans.len(), 1, "the orphan timer was armed before the CAS");
    let subject = registers.marker_segment(&orphans[0]).await.expect("subject").expect("the marker carries its subject");
    assert_eq!(subject.db, db);
    assert_eq!(subject.members.len(), genesis.members.len());
    assert!(!y.log.query(&segment).await.expect("query").fenced);

    // x crashes: the keepers stop hearing from it.
    shared.silence(key(1));
    runner(&registers, &p, "y", &y, &storage).pass_prefix(orphans[0].prefix(), orphans[0].at).await.expect("pass");

    assert!(y.log.query(&segment).await.expect("query").fenced, "the timer fenced the segment");
    let after = head(&y.log, db).await;
    let Head::Hot { writer, genesis: next, .. } = &after.head else { panic!("not awake") };
    assert_eq!(*writer, key(2), "y failed x over");
    assert!(matches!(&next.predecessor, Predecessor::Segment { id, .. } if *id == segment.id), "the new segment continues x's");
    assert_eq!(y.lifecycle.writing(), vec![db]);
    assert!(registers.marker_segment(&orphans[0]).await.expect("read").is_none(), "the fired timer settled");
}

/// A failed fencer fenced x's segment while x was briefly silent to the keepers: x's next append is refused `Fenced`.
/// x withdraws, reseals the head onto fresh members with itself as writer, opens a fresh writer on it, and keeps
/// serving there.
#[tokio::test]
async fn a_writer_that_sees_fenced_reseals_and_keeps_serving() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert!(!x.lifecycle.reseal(db).await.expect("nothing to reseal"), "a healthy writer does not reseal");
    let before = head(&x.log, db).await;
    let old = before.head.segment().expect("awake");

    shared.silence(key(1));
    shared.as_writer(key(2)).fence(&old).await.expect("a failed fencer's fence");
    let record = || vec![Record::plain(Bytes::from_static(b"r"))];
    assert_eq!(x.log.append(&old, old.genesis.base, record()).await.map(|appended| appended.end), Err(LogError::Fenced));
    assert!(x.lifecycle.writer(db).expect("writer").needs_reseal());

    assert!(x.lifecycle.reseal(db).await.expect("reseal"));
    let after = head(&x.log, db).await;
    let new = after.head.segment().expect("still awake");
    assert!(matches!(after.head, Head::Hot { writer, .. } if writer == key(1)), "x is still the writer");
    assert_ne!(new.id, old.id, "on a fresh segment");
    assert_eq!(after.version, HeadVersion(before.version.0 + 1));
    assert_eq!(x.lifecycle.version(db), Some(after.version), "the fresh writer holds the new head version");
    assert_eq!(x.lifecycle.writing(), vec![db]);
    assert_eq!(x.log.append(&new, new.genesis.base, record()).await.map(|appended| appended.end), Ok(new.genesis.base), "x keeps serving");
    assert!(!x.lifecycle.reseal(db).await.expect("once"), "the fresh segment needs no reseal");
}

/// IDEAL §0.1's roll: once its segment is within `ROLL_LEAD` of `D_SEG` by the keepers' clocks (`roll_due`), the writer
/// self-seals onto a fresh segment, a fresh `K_S` and fresh members, from the writer tick's `reseal`, and keeps
/// serving. Logkeeper never rolls on its own: it only turns `needs_reseal`. The roll drops nothing, so the old
/// segment's key stays.
#[tokio::test]
async fn a_writer_whose_segment_nears_d_seg_rolls_onto_a_fresh_segment() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    shared.set_time(0);
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let before = head(&x.log, db).await;
    let old = before.head.segment().expect("awake");
    let rolls_at = i64::try_from((rtdb_logkeeper::log::D_SEG - rtdb_logkeeper::log::ROLL_LEAD).as_micros()).unwrap();

    shared.set_time(rolls_at - 1);
    assert!(!x.lifecycle.reseal(db).await.expect("not yet"), "a segment short of the roll lead does not roll");
    shared.set_time(rolls_at);
    assert!(x.lifecycle.writer(db).expect("writer").needs_reseal(), "within the roll lead of D_SEG: the writer must roll");
    assert!(x.lifecycle.reseal(db).await.expect("roll"));
    let after = head(&x.log, db).await;
    let new = after.head.segment().expect("still awake");
    assert!(matches!(after.head, Head::Hot { writer, .. } if writer == key(1)), "x is still the writer");
    assert_ne!(new.id, old.id, "on a fresh segment");
    assert_eq!(new.genesis.base, old.genesis.base, "nothing was appended, so the fresh segment starts where the old one did");
    assert_eq!(after.version, HeadVersion(before.version.0 + 1));
    assert!(shared.holds_key(old.id), "a roll drops nothing: the old segment's key stays until a covered drop");
    let record = || vec![Record::plain(Bytes::from_static(b"r"))];
    assert_eq!(x.log.append(&new, new.genesis.base, record()).await.map(|appended| appended.end), Ok(new.genesis.base), "x keeps serving");
    assert!(!x.lifecycle.reseal(db).await.expect("once"), "the fresh segment is young");
}

/// The writer tick rolls a segment up to a tick after it is `D_SEG` old: a park in that window rolls first and parks from
/// the fresh segment.
#[tokio::test]
async fn a_park_of_a_segment_past_d_seg_rolls_first_and_parks() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    shared.set_time(0);
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let before = head(&x.log, db).await;

    shared.set_time(i64::try_from(rtdb_logkeeper::log::D_SEG.as_micros()).unwrap());
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    assert!(matches!(parked.head, Head::Cold { .. }), "{parked:?}");
    assert_eq!(parked.version, HeadVersion(before.version.0 + 2), "a roll, then the park");
    assert!(x.lifecycle.writing().is_empty());
}

/// IDEAL §0.1's drop rule, on the segment a roll leaves behind: it is dropped only under a checkpoint whose `through`
/// reaches its end `E(S)`. An older checkpoint is refused `Needed` and leaves the segment and its key; a later park's
/// checkpoint covers it, and the drop deletes `K_S`.
#[tokio::test]
async fn a_rolled_segment_is_dropped_only_under_a_checkpoint_that_covers_its_end() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    shared.set_time(0);
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    let older = parked_checkpoint(&x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let segment = head(&x.log, db).await.head.segment().expect("awake");
    x.log.append(&segment, segment.genesis.base, vec![Record::plain(Bytes::from_static(b"r"))]).await.expect("append");
    // The roll fences the segment and leaves it behind, dropping nothing.
    shared.set_time(i64::try_from(rtdb_logkeeper::log::D_SEG.as_micros()).unwrap());
    assert!(x.lifecycle.reseal(db).await.expect("roll"));
    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let covering = head(&x.log, db).await.head.checkpoint().cloned().expect("the park's checkpoint");
    assert!(older.through < segment.genesis.base && covering.through >= segment.genesis.base);

    assert_eq!(x.log.drop_segment(&segment, &older).await, Err(LogError::Needed { through: segment.genesis.base }),
        "a checkpoint short of E(S) drops nothing");
    assert!(shared.holds_key(segment.id), "the refused drop left the segment's key");
    assert_eq!(x.log.read(&segment, segment.genesis.base, 10).await.expect("still readable").records.len(), 1);
    x.log.drop_segment(&segment, &covering).await.expect("a covered drop");
    assert!(!shared.holds_key(segment.id), "the covered drop deleted K_S");
    assert_eq!(x.log.read(&segment, segment.genesis.base, 10).await.map(|page| page.records.len()), Err(LogError::Punctured));
}

/// The parker drops the segment its park leaves behind, under the park's own checkpoint: its `K_S` and keeper bytes are
/// gone once the `Cold` head is confirmed. A wake continues from the checkpoint's end and chain, never from those
/// bytes, and serves on.
#[tokio::test]
async fn a_park_drops_the_segment_it_leaves_behind_and_a_wake_continues_its_chain() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let segment = head(&x.log, db).await.head.segment().expect("awake");
    let record = |bytes: &'static [u8]| vec![Record::plain(Bytes::from_static(bytes))];
    x.log.append(&segment, segment.genesis.base, record(b"a")).await.expect("append");
    x.log.append(&segment, Lsn(segment.genesis.base.0 + 1), record(b"b")).await.expect("append");

    assert_eq!(x.lifecycle.park(db).await.expect("park"), Outcome::Done);
    let parked = head(&x.log, db).await;
    let Head::Cold { through, chain, .. } = &parked.head else { panic!("parked") };
    assert_eq!(*through, Lsn(segment.genesis.base.0 + 1), "the park's checkpoint reaches the segment's end");
    assert!(!shared.holds_key(segment.id), "the park deleted the segment's K_S");
    assert_eq!(x.log.read(&segment, segment.genesis.base, 10).await.map(|page| page.records.len()), Err(LogError::Punctured),
        "and its keeper bytes are unreadable");

    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let woken = head(&x.log, db).await.head.segment().expect("awake");
    let Predecessor::Checkpoint(continued) = &woken.genesis.predecessor else { panic!("woken from the parked checkpoint") };
    assert_eq!((continued.through, continued.chain), (*through, *chain), "the wake continues the parked end and chain");
    assert_eq!(woken.genesis.base, Lsn(through.0 + 1));
    assert_eq!(x.log.append(&woken, woken.genesis.base, record(b"c")).await.map(|appended| appended.end), Ok(woken.genesis.base),
        "it serves on");
}

/// A park whose seal is refused, or whose outcome is unknown, confirms no `Cold` head, so the parker drops nothing:
/// the segment and its key stay for the next writer or the collector.
#[tokio::test]
async fn a_park_whose_seal_fails_drops_nothing() {
    use rtdb_logkeeper::log::memory::{FaultLog, LogCall};
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let faults = Arc::new(FaultLog::new(Arc::new(shared.as_writer(key(1)))));
    let x = node(&registers, &storage, vec![(p.clone(), Arc::clone(&faults) as Arc<dyn Log>)], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let segment = head(&x.log, db).await.head.segment().expect("awake");

    faults.inject(LogCall::Seal, LogError::Unavailable);
    assert!(x.lifecycle.park(db).await.is_err(), "the seal's outcome is unknown");
    assert!(matches!(head(&x.log, db).await.head, Head::Hot { .. }), "nothing was sealed");
    assert!(shared.holds_key(segment.id), "no Cold head is confirmed, so the segment keeps its key");
}

/// The old writer fences its own segment (`fence_for_move`) and withdraws; the target's `Takeover` seals
/// `Hot{itself}` at once, since keepers let anyone fence a fenced segment, and continues the fenced segment. Before
/// the old writer's fence, the same takeover is refused: the writer is alive.
#[tokio::test]
async fn a_planned_moves_takeover_succeeds_without_waiting_out_q() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let old = head(&x.log, db).await.head.segment().expect("awake");
    assert_eq!(y.lifecycle.wake(db, true).await.expect("early takeover"), Outcome::Redirect { writer: key(1) });

    assert_eq!(x.lifecycle.move_writer(db, key(2)).await.expect("move"), Outcome::Redirect { writer: key(2) });
    assert!(x.lifecycle.writing().is_empty(), "the old writer withdrew");
    assert!(x.log.query(&old).await.expect("query").fenced, "the old writer fenced its own segment");

    assert_eq!(y.lifecycle.wake(db, true).await.expect("takeover"), Outcome::Writing { db });
    let Head::Hot { writer, genesis, .. } = head(&y.log, db).await.head else { panic!("not awake") };
    assert_eq!(writer, key(2), "the target sealed Hot{{itself}}");
    assert!(matches!(genesis.predecessor, Predecessor::Segment { id, .. } if id == old.id));
    assert_eq!(y.lifecycle.writing(), vec![db]);
}

// -------------------------------------------------------------------------------------------------
// The adapter handoff: the successor's seal

/// Storage's `adapter_handoff` on `node`, the writer of `db`: it fences its own segment, withdraws the writer and
/// replies the head version its seat stands at and its key (the successor's epoch is that version + 1).
async fn hand_off(storage: &FakeStorage, node: &Node, db: Db) -> (HeadVersion, WriterKey, SegmentRef) {
    let current = head(&node.log, db).await;
    let Head::Hot { writer, .. } = &current.head else { panic!("not awake") };
    let segment = current.head.segment().expect("awake");
    storage.withdrawn.lock().push(segment.id);
    node.log.fence(&segment).await.expect("the old writer fences its own segment");
    (current.version, *writer, segment)
}

/// x hands off; its writer tick releases the withdrawn writer rather than reseal over the fenced segment. y seals over
/// with the handed-off version: its seal installs `Hot{y}` at that version + 1, the epoch the handoff replied, and its
/// writer opens on the head that CAS returned. A repeat seals nothing.
#[tokio::test]
async fn a_handoffs_successor_seals_the_next_version() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(2))) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let (handed, last_writer, old) = hand_off(&storage, &x, db).await;
    assert_eq!(last_writer, key(1));

    assert!(!x.lifecycle.reseal(db).await.expect("tick"), "a withdrawn writer is released, not resealed");
    assert!(x.lifecycle.writing().is_empty());
    assert_eq!(head(&x.log, db).await.version, handed, "the head still names the old writer");

    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("seal"), Outcome::Writing { db });
    let won = head(&y.log, db).await;
    assert_eq!(won.version, HeadVersion(handed.0 + 1), "the seal installed the epoch the handoff replied");
    let Head::Hot { writer, genesis, .. } = &won.head else { panic!("not awake") };
    assert_eq!(*writer, key(2), "the successor sealed Hot{{itself}}");
    assert!(matches!(&genesis.predecessor, Predecessor::Segment { id, .. } if *id == old.id), "and continues x's segment");
    assert_eq!(y.lifecycle.version(db), Some(won.version), "its writer opened on the head its own CAS installed");
    assert_eq!(y.lifecycle.writing(), vec![db]);

    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("repeat"), Outcome::Writing { db });
    assert_eq!(head(&y.log, db).await.version, won.version, "a repeat seals nothing");
}

/// z seals over the same handoff between y's read of the head and y's CAS. y's seal loses; y does not seal again but
/// re-reads the head and redirects to z. Exactly one seal landed.
#[tokio::test]
async fn a_concurrent_seal_wins_and_the_successor_redirects() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let hooked = Hooked::new(Arc::new(shared.as_writer(key(2))));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::clone(&hooked) as Arc<dyn Log>)], "y", key(2));
    let z = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(3))) as Arc<dyn Log>)], "z", key(3));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let (handed, last_writer, _) = hand_off(&storage, &x, db).await;

    let rival = Arc::clone(&z.lifecycle);
    hooked.before_seal(move || Box::pin(async move {
        assert_eq!(rival.seal_handoff(db, handed, last_writer).await.expect("z seals"), Outcome::Writing { db });
    }));
    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("y seals"), Outcome::Redirect { writer: key(3) });

    let current = head(&y.log, db).await;
    assert!(matches!(current.head, Head::Hot { writer, .. } if writer == key(3)), "z's seal won");
    assert_eq!(current.version, HeadVersion(handed.0 + 1), "exactly one seal landed");
    assert!(y.lifecycle.writing().is_empty(), "the losing successor holds no writer");
    assert_eq!(z.lifecycle.writing(), vec![db]);
}

/// y arms its seal's timers and dies before its seal. The head still names x, whose writer storage withdrew. The
/// `awake` timer x's wake armed fires on x: the withdrawn writer is released and x seals the head onward to a fresh
/// segment of its own, so the database serves again. y's seal, retried late, follows the head.
#[tokio::test]
async fn a_successor_that_dies_before_its_seal_leaves_the_database_to_the_awake_timer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let hooked = Hooked::new(Arc::new(shared.as_writer(key(2))));
    let y = node(&registers, &storage, vec![(p.clone(), Arc::clone(&hooked) as Arc<dyn Log>)], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let (handed, last_writer, old) = hand_off(&storage, &x, db).await;

    let (reached, at_seal) = tokio::sync::oneshot::channel();
    hooked.before_seal(move || Box::pin(async move {
        let _ = reached.send(());
        std::future::pending::<()>().await;
    }));
    let sealer = Arc::clone(&y.lifecycle);
    let seal = tokio::spawn(async move { sealer.seal_handoff(db, handed, last_writer).await });
    at_seal.await.expect("the handoff seal reached its CAS");
    seal.abort();
    let _ = seal.await;
    assert!(y.lifecycle.writing().is_empty());
    assert_eq!(head(&x.log, db).await.version, handed, "nothing sealed");

    let awake = markers(&registers, &p, db, DueKind::Awake).await;
    assert!(!awake.is_empty(), "x's wake left its awake timer");
    runner(&registers, &p, "x", &x, &storage).pass_prefix(awake[0].prefix(), now_ms() + 3_600_000).await.expect("pass");

    let after = head(&x.log, db).await;
    let Head::Hot { writer, segment, .. } = &after.head else { panic!("not awake") };
    assert_eq!(*writer, key(1), "x sealed the head onward");
    assert_ne!(*segment, old.id, "onto a fresh segment");
    assert_eq!(after.version, HeadVersion(handed.0 + 1));
    assert_eq!(x.lifecycle.writing(), vec![db]);
    assert!(!x.lifecycle.writer(db).expect("writer").withdrawn(), "a fresh writer serves");

    assert_eq!(y.lifecycle.seal_handoff(db, handed, last_writer).await.expect("late seal"), Outcome::Redirect { writer: key(1) });
    assert_eq!(head(&y.log, db).await.version, after.version, "a late handoff seal seals nothing");
}

#[tokio::test]
async fn may_serve_refuses_a_loss_successor_its_parents_head_does_not_name() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let o = node(&registers, &storage, vec![(p.clone(), Arc::new(MemoryLog::default().as_writer(key(3))) as Arc<dyn Log>)], "o", key(3));
    let lost = created(&o, "n").await;
    let durable = parked_checkpoint(&o, lost).await;
    for parent in [lost, Db(uuid::Uuid::new_v4())] {
        let successor = Db(uuid::Uuid::new_v4());
        let point = storage.loss_successor_root(parent, DurablePoint::Checkpoint(Box::new(durable.clone())), successor).await.expect("successor root");
        o.log.create(db_id(successor), point.fork_root.clone()).await.expect("create");
        assert!(!storage.may_serve(successor, &point.fork_root).await.expect("may serve"), "a parent with no lost End, or no head");
        assert_eq!(o.lifecycle.wake(successor, false).await.unwrap_err().code, LOSS_UNDECLARED);
        assert!(matches!(head(&o.log, successor).await.head, Head::Cold { .. }), "a refused wake seals nothing");
    }
}

#[tokio::test]
async fn logkeepers_head_registers_are_compare_and_set_on_the_nodes_store() {
    use rtdb_logkeeper::log::logkeeper::{Condition, RegisterError, RegisterStore};
    let heads = super::HeadRegisters(Arc::clone(registers().store()));
    let key = "head/pool/0a/00000000000000000000000000000007";
    assert_eq!(heads.get(key).await, Ok(None));
    let first = heads.put(key, Bytes::from_static(b"cold"), Condition::Absent).await.unwrap();
    assert_eq!(heads.put(key, Bytes::from_static(b"again"), Condition::Absent).await, Err(RegisterError::Lost), "create-only");
    let second = heads.put(key, Bytes::from_static(b"hot"), Condition::Matches(first.clone())).await.unwrap();
    assert_eq!(heads.put(key, Bytes::from_static(b"stale"), Condition::Matches(first)).await, Err(RegisterError::Lost));
    assert_eq!(heads.get(key).await, Ok(Some((Bytes::from_static(b"hot"), second))));
}

const LIMITS: LogLimits = LogLimits { quiet_ms: 1000, quota_bytes: 1 << 30, max_record_bytes: 1 << 20, db_log: rtdb_logkeeper::LogId(9) };

async fn certified(authority: &Arc<rtdb_identity::FakeAuthority>) -> rtdb_identity::NodeIdentity {
    let subject = rtdb_identity::Subject {
        node: rtdb_identity::NodeId(uuid::Uuid::new_v4()),
        scope: rtdb_identity::Scope::new("cell", "pool").unwrap(),
    };
    rtdb_identity::NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

fn discovery() -> Arc<rtdb_logkeeper::log::logkeeper::HintDiscovery> { Arc::default() }

/// A serving keeper's hint, decoded from its canonical bytes (`KeeperHint::bytes`, v4) so the test names no field the
/// pinned Logkeeper has and its main has dropped.
fn hint(keeper: u128, zone: &str, expires_at_ms: u64) -> rtdb_logkeeper::log::logkeeper::KeeperHint {
    fn text(out: &mut Vec<u8>, text: &str) {
        out.extend_from_slice(&u16::try_from(text.len()).unwrap().to_be_bytes());
        out.extend_from_slice(text.as_bytes());
    }
    let mut out = b"logkeeper/keeper-hint/v5\0".to_vec();
    out.extend_from_slice(&keeper.to_be_bytes());
    text(&mut out, zone);
    text(&mut out, &format!("10.0.0.{keeper}:5448"));
    out.extend_from_slice(&1u16.to_be_bytes());
    out.extend_from_slice(&rtdb_logkeeper::log::LOG_FORMAT.to_be_bytes());
    out.push(0); // serving
    out.extend_from_slice(&expires_at_ms.to_be_bytes());
    out.extend_from_slice(&10u64.to_be_bytes()); // free
    rtdb_logkeeper::log::logkeeper::KeeperHint::decode(&out).expect("a v5 keeper hint")
}

#[tokio::test]
async fn a_node_reads_the_keepers_from_their_own_hints_and_skips_other_objects() {
    let registers = registers();
    let store = registers.store();
    let far = u64::try_from(rtdb_directory::now_ms()).unwrap() + 60_000;
    let hints = [hint(1, "a", far), hint(2, "b", far), hint(3, "c", far), hint(4, "c", 1)];
    for hint in &hints {
        let key = format!("keeper/cell/{}/00/{:032x}", hint.zone, hint.keeper.0);
        store.put(&key, hint.bytes(), rtdb_directory::Expect::Absent).await.unwrap();
    }
    store.put("keeper/cell/epoch/0000000001/x", b"not a hint".to_vec(), rtdb_directory::Expect::Absent).await.unwrap();
    store.put("keeper/other/a/00/x", hint(9, "a", far).bytes(), rtdb_directory::Expect::Absent).await.unwrap();
    let mut read = super::keeper_hints(store.as_ref(), "cell").await.unwrap();
    read.sort_by_key(|hint| hint.keeper.0);
    assert_eq!(read, hints.to_vec(), "every hint of the cell, expired or not, and no other object or other cell's hint");
    let eligible = read.iter().filter(|hint| hint.eligible(far - 30_000)).count();
    assert_eq!(eligible, 3, "an expired hint takes no new segment");
}

async fn keeper_logs() -> (Arc<super::LogkeeperLogs>, WriterKey) {
    use rtdb_logkeeper::log::logkeeper::{self, KeeperPort, MemoryKeepers};
    let authority = rtdb_identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600)).unwrap();
    let identity = certified(&authority).await;
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms);
    let registers = registers();
    let me = identity.key().digest();
    let cell = rtdb_logkeeper::log::CellId::new("cell").unwrap();
    let port: Arc<dyn KeeperPort> = keepers.port(me, rtdb_logkeeper::log::NodeId(identity.node().0.as_u128()), cell, pool_id(&pool("pool")).unwrap());
    let discovery = discovery();
    let transport = logkeeper::connect(&identity, Arc::clone(&discovery)).unwrap();
    let logs = super::LogkeeperLogs::over(&identity, transport, discovery, port, &registers, keepers.members(), LIMITS, keepers.identities(), Arc::new(rtdb_logkeeper::log::MemorySegmentKeys::new())).unwrap();
    (logs, WriterKey(me))
}

#[tokio::test]
async fn a_node_writes_its_heads_on_the_in_process_keepers_under_its_certificates_key() {
    let (logs, writer_key) = keeper_logs().await;
    let log = logs.of(&pool("pool")).unwrap();
    assert_eq!(log.limits(), Some(LIMITS));
    let db = db_id(Db(uuid::Uuid::from_u128(7)));
    let born = log.create(db, Bytes::from_static(b"empty")).await.unwrap();
    let won = log.seal(db, born.version, Next::Hot { writer: writer_key, checkpoint: None }).await.unwrap();
    assert!(matches!(won.head, Head::Hot { writer, .. } if writer == writer_key));
    let segment = won.head.segment().unwrap();
    log.append(&segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"a"))]).await.unwrap();
}

#[tokio::test]
async fn the_pool_log_uses_the_shared_parent_root_cache_for_fork_adoption() {
    let (logs, writer) = keeper_logs().await;
    let log = logs.of(&pool("pool")).unwrap();
    let roots = logs.parent_roots().unwrap();
    let parent = DbId(uuid::Uuid::from_u128(7));
    let child = DbId(uuid::Uuid::from_u128(8));
    // The parent writes one record and parks on the checkpoint its fence certifies.
    let born = log.create(parent, Bytes::from_static(b"empty")).await.unwrap();
    let woken = log.seal(parent, born.version, Next::Hot { writer, checkpoint: None }).await.unwrap();
    let segment = woken.head.segment().unwrap();
    log.append(&segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"a"))]).await.unwrap();
    let (end, chain, _) = log.fence(&segment).await.unwrap().check(&segment, log.verifier()).unwrap();
    let root = Bytes::from_static(b"parent root");
    let parked = log.seal(parent, woken.version, Next::Cold { root, through: end, chain, leaves: Vec::new(), last_masking: Lsn(0) })
        .await.unwrap();
    let checkpoint = parked.head.checkpoint().cloned().expect("a park from Hot carries a checkpoint");
    let basis = RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: checkpoint.through };
    let (through, chain, last_masking) = rtdb_logkeeper::log::fork_child(&checkpoint, checkpoint.through);
    let adopt = || log.adopt(child, Bytes::from_static(b"child root"), through, chain, basis.clone(), last_masking, HeadVersion(0));

    assert_eq!(adopt().await.unwrap_err(), LogError::RootUnavailable, "the parent's root is fetched to check the basis");
    assert_eq!(log.head(child).await.unwrap_err(), LogError::NotFound);
    roots.remember(log.db_ref(parent), &parked.head, log.verifier());

    let born = adopt().await.unwrap();
    let woken = log.seal(child, born.version, Next::Hot { writer, checkpoint: None }).await.unwrap();
    assert_eq!(woken.head.segment().unwrap().genesis.base, Lsn(through.0 + 1));
}

#[tokio::test]
async fn a_node_whose_keeper_transport_names_another_key_is_refused_at_startup() {
    use rtdb_logkeeper::log::logkeeper::{self, KeeperPort, MemoryKeepers};
    let authority = rtdb_identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600)).unwrap();
    let identity = certified(&authority).await;
    let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms);
    let cell = rtdb_logkeeper::log::CellId::new("cell").unwrap();
    let port: Arc<dyn KeeperPort> = keepers.port([7; 32], rtdb_logkeeper::log::NodeId(identity.node().0.as_u128()), cell, pool_id(&pool("pool")).unwrap());
    let discovery = discovery();
    let transport = logkeeper::connect(&identity, Arc::clone(&discovery)).unwrap();
    let refused = super::LogkeeperLogs::over(&identity, transport, discovery, port, &registers(), keepers.members(), LIMITS, keepers.identities(), Arc::new(rtdb_logkeeper::log::MemorySegmentKeys::new())).err().unwrap();
    assert_eq!(refused.code, super::WRITER_KEY_MISMATCH);
}

#[tokio::test]
async fn the_keepers_transport_presents_the_node_certificates_key() {
    let authority = rtdb_identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600)).unwrap();
    let identity = certified(&authority).await;
    let logs = super::LogkeeperLogs::connect(&identity, &registers(), LIMITS, Arc::new(rtdb_logkeeper::log::MemorySegmentKeys::new())).await.unwrap();
    assert_eq!(logs.of(&pool("pool")).unwrap().limits(), Some(LIMITS));
    assert_eq!(logs.refresh_keepers().await.unwrap(), 0, "a cell whose keepers advertise nothing yet has none to place on");
    logs.renew(&identity).unwrap();
}

#[tokio::test]
async fn fresh_read_reports_the_probed_cut_when_local_apply_is_ahead() {
    use super::fresh::{Answered, FreshProbes, Freshness, Local, position};

    struct Applied(Lsn);

    impl Local for Applied {
        fn applied(&self) -> Lsn {
            self.0
        }

        fn reach(&self, at: Lsn, _within: Duration) -> Fut<'_, bool> {
            ok(self.0 >= at)
        }
    }

    let db = Db(uuid::Uuid::from_u128(1));
    let writer = key(1);
    let log: Arc<dyn Log> = Arc::new(MemoryLog::default().as_writer(writer));
    let probe = FreshProbes::new(Arc::clone(&log)).of(db);
    let local = Applied(Lsn(2));
    let cold = log.create(db_id(db), Bytes::new()).await.unwrap();

    assert_eq!(
        position(&probe, &local, Freshness::Fresh, Duration::ZERO)
            .await
            .unwrap(),
        Answered { at: Lsn(0), fresh: true },
    );

    let hot = log
        .seal(db_id(db), cold.version, Next::Hot { writer, checkpoint: None })
        .await
        .unwrap();
    let segment = hot.head.segment().unwrap();
    log.append(&segment, Lsn(1), vec![Record::plain(Bytes::new())])
        .await
        .unwrap();

    assert_eq!(
        position(&probe, &local, Freshness::Fresh, Duration::ZERO)
            .await
            .unwrap(),
        Answered { at: Lsn(1), fresh: true },
    );
}
