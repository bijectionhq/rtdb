//! The cell's test fixture: storage and writer doubles, and a cell of nodes over memory logs, for the cell's gate
//! tests and for the control process's tests of the acts it sends.

use rtdb_store::ObjectStore as _;
pub(crate) use std::collections::HashMap;
pub(crate) use std::sync::Arc;
pub(crate) use std::sync::atomic::{AtomicBool, Ordering};
pub(crate) use std::time::Duration;

pub(crate) use bytes::Bytes;
pub(crate) use parking_lot::Mutex;
pub(crate) use rtdb_store::register::{Cell, Db, Millis, NodeId, Pool};
pub(crate) use rtdb_cell::registers::Registers;
pub(crate) use rtdb_store::memory::MemoryStore;
pub(crate) use rtdb_cell::due_queue::{DueKind, DueMarker};
pub(crate) use rtdb_cell::records::{MemberRecord, MemberRole};
pub(crate) use rtdb_cell::records::SurvivingCut;
pub(crate) use rtdb_cell::records::NameRecord;
pub(crate) use rtdb_cell::records::HistoryPolicy;
pub(crate) use rtdb_cell::records::WriterAdmission;
pub(crate) use logkeeper_contract::{
    BatchSeal, BoxFuture, CellId, Checkpoint, CheckpointEvidence, Clock, DbRef, Digest32, DurablePoint, FenceCertificate,
    FetchedRoot, Fresh, Head, HeadVersion, Heads, IdentityVerifier, KeyDigest, Lsn, Maintenance, Member, Next, NodeId as LogNode,
    Page, PoolId, Predecessor, Query, ReadResult, HeadReads, SegmentReads, Record, Refusal, RootBasis, RootFetch, Scope, Sealed, SegmentId, SegmentRef,
    Versioned, Witnessed, WriteError, WriteResult, Writer as LogWriter, root_digest,
};
pub(crate) use logkeeper_testkit::{LogCall, MemoryLog, MemoryLogWorld};
pub(crate) use rtdb_unit_store::crypt::lineage::ChildBirth;
pub(crate) use rtdb_fold_persisted::placed_roots::recovery::Withdrawn;
pub(crate) use rtdb_fold_persisted::history::Restore;
pub(crate) use rtdb_history::lineage::restore::{RestoreCutProof, RestoreScopeChange, RestoredCutSeal};
pub(crate) use rtdb_log::writer_seal::WriterSeal;
pub(crate) use rtdb_writer::{RecordedRestore, Roll};
pub(crate) use rtdb_log::{DatabaseLog, PoolLog, log_error, write_error};
pub(crate) use rtdb_log::log_address;
pub(crate) use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

pub(crate) use rtdb_cell::routing::{CellRouter as Edge, Next as EdgeNext, RouteControl as Control, writer_key_hex};
pub(crate) use rtdb_cell::decide::{LOSS_UNDECLARED, NOT_LOST};
pub(crate) use rtdb_cell::decide::{LossEvidence, Outcome};
pub(crate) use rtdb_cell::lifecycle::{CellLifecycle, LifecycleLogs, Options, Timing};
pub(crate) use rtdb_value::coord::TerminalCut;
pub(crate) use rtdb_cell::seam::{BirthStorage, ChildWindow, DisposalStorage, DisposalWriter, Durable, ForkAt, ForkPoint, ForkSelection, ForkStorage, ForkWriter, Fut, LifecycleStorage, LossStorage, Owed, ParkWriter, ParkedStorage, PreparedPark, RestoreCheck, RestoreStorage, RestoreWriter, SeatStorage, SeatWriter, SettledHead, SourceWriter, SuspensionWriter, WriterPorts};
pub(crate) use rtdb_cell::lifecycle::{restore_points::{ReadableFloor, RestorableRange, RestorePoints}, source_declaration::SourceDeclaration};
pub(crate) use rtdb_cell::lifecycle::DueTimers;
pub(crate) use rtdb_cell::PoolLogs;

/// What the fake storage holds of a database's newest flush.
#[derive(Clone)]
struct Flushed {
    checkpoint: Checkpoint,
    root: Bytes,
}

pub(crate) fn pool_id(pool: &Pool) -> Result<PoolId> {
    PoolId::new(pool.as_str()).ok_or_else(|| Anomaly::incorrect("rtdb.multi/pool", format!("{pool} is not a pool name")))
}

pub fn key(n: u8) -> KeyDigest { [n; 32] }

fn ok<T: Send + 'static>(value: T) -> Fut<'static, T> { Box::pin(async move { Ok(value) }) }

// -------------------------------------------------------------------------------------------------
// Storage and writer doubles

struct FakeWriter {
    log: DatabaseLog,
    /// The capability the seal returned, until the self-seal withdraws it.
    capability: tokio::sync::Mutex<Option<Box<dyn LogWriter>>>,
    db: Db,
    /// The segment the capability writes and the head version naming it, which a roll in place replaces together.
    seated: Mutex<(SegmentRef, HeadVersion)>,
    owed: Arc<Mutex<Vec<Owed>>>,
    /// The history window, shared with the storage double (storage keeps it in the database's fold).
    window: Arc<Mutex<Duration>>,
    /// Each database's birth window, shared with the storage double.
    born: Arc<Mutex<HashMap<Db, Duration>>>,
    /// The segments whose writer storage withdrew on its own (an adapter handoff), shared with the storage double.
    withdrawn: Arc<Mutex<Vec<SegmentId>>>,
    /// Each database's newest flushed checkpoint, shared with the storage double.
    flushed: Arc<Mutex<HashMap<Db, Flushed>>>,
    /// The storage double's object store.
    objects: Arc<rtdb_store::memory::MemoryStore>,
    /// The root objects storage writes, shared with the storage double.
    roots: Arc<FakeRoots>,
    /// What every database's fold holds of its source, shared with the storage double.
    source_fold: Arc<Mutex<SourceFold>>,
    /// The writer key of the node this writer runs on.
    writer: KeyDigest,
    /// Set while every park fails, as one whose node stops between its source bind and its park.
    refuse_park: Arc<AtomicBool>,
    /// What the writer admits, as the wake read the suspension register.
    admission: WriterAdmission,
    /// The ends of the segments this writer rolled past in place, oldest first, or holds as its tail.
    rolled: Mutex<Vec<u64>>,
    /// The head through which this writer read its segments: below its log's floor, as storage's `drop_limit` reads it.
    read_from: Mutex<u64>,
    /// The suspension double the storage double shares: the planted record, the failing reading, and what was read.
    suspended: Arc<SuspendedReads>,
}

/// What a suspended writer's readings find, shared by the storage double with its writers.
#[derive(Default)]
pub struct SuspendedReads {
    /// The position of a record that is not erasure, planted for a reading to find.
    pub non_erase_at: Mutex<Option<u64>>,
    /// Set while every reading fails.
    pub unavailable: AtomicBool,
    pub(crate) readable_from: std::sync::atomic::AtomicU64,
    pub(crate) flush_on_park: AtomicBool,
    /// Set while a failed reading's segment waits within the margin of an open erase's deadline.
    pub within_margin: AtomicBool,
    /// The incidents raised for a failed reading within the margin.
    pub late_incidents: std::sync::atomic::AtomicU64,
    /// Each database's head through which its segments were read: what may drop.
    pub read_through: Mutex<HashMap<Db, u64>>,
    /// The ends of every reading, in order, by database.
    pub readings: Mutex<HashMap<Db, Vec<rtdb_writer::SegmentReading>>>,
}

/// A source the writer double bound: what the database's fold would hold.
#[derive(Clone, Debug, PartialEq)]
pub struct BoundSource {
    pub source: SourceDeclaration,
    pub cursor: Option<rtdb_source_state::Cursor>,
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
    pub writer: KeyDigest,
}

impl SourceFold {
    /// Applies a command of `db`'s writer `writer` under `retry_key`, or answers the receipt a repeat finds: the
    /// position of the record that applied it.
    fn apply(&mut self, db: Db, writer: KeyDigest, retry_key: Vec<u8>, command: impl FnOnce(&mut HashMap<Db, BoundSource>) -> Result<()>, bind: bool) -> Result<u64> {
        if let Some(at) = self.receipts.get(&(db, retry_key.clone())) { return Ok(*at); }
        command(&mut self.bound)?;
        self.applied.push(AppliedSourceCommand { db, bind, writer });
        let at = self.applied.len() as u64;
        self.receipts.insert((db, retry_key), at);
        Ok(at)
    }
}

/// The source kind no node of the double registers: a binding of it is refused before anything is folded.
pub const UNREGISTERED_SOURCE_KIND: &str = "kafka";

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
            Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, root, basis }) | Head::End { root: Some(root), end: through, chain, basis, .. } => {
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
    if window.is_zero() || window > rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW {
        return Err(Anomaly::incorrect("rtdb.multi/history-window", "birth window out of bounds"));
    }
    Ok(window)
}

/// Wakes and parks `db` on `node`: the checkpoint its parked head now carries, its newest durable point.
pub async fn parked_checkpoint(node: &Node, db: Db) -> Checkpoint {
    assert_eq!(node.lifecycle.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert_eq!(node.lifecycle.park(db).await.expect("park"), Outcome::Done);
    head(&node.log, db).await.value.checkpoint().cloned().expect("a park from Hot carries a checkpoint")
}

/// The system time the fakes record for a cut at `position`.
pub fn cut_time_at(position: u64) -> Option<i64> { (position > 0).then(|| position as i64 * 100) }

/// The cut the storage double reads every birth root at.
pub const ROOT_CUT: SurvivingCut = SurvivingCut { position: 42, time_micros: Some(4_200) };

/// The root bytes the fakes cut through `through`: a park's and a flush's alike, so a checkpoint's root is known from
/// its position.
pub(crate) fn root_at(through: Lsn) -> Bytes { Bytes::from(format!("root@{}", through.0)) }

/// A fork child's root: its resolved window, recorded as its birth window.
/// Its basis is `Fork` over `parent`, the checkpoint the inherited root carries, capped at its `through`.
async fn born_child(
    objects: &dyn rtdb_unit_store::ObjectStore, born: &Mutex<HashMap<Db, Duration>>, parent: Db, child: Db, parent_window: Duration,
    window: ChildWindow, from: Checkpoint, selection: Option<ForkSelection>,
) -> Result<ForkPoint> {
    let resolved = birth_window(window.of(parent_window))?;
    born.lock().insert(child, resolved);
    let cap = from.through;
    let basis = RootBasis::Fork { parent: Box::new(from), cap };
    let filtered = selection.map(|selection| {
        Ok::<_, Anomaly>(rtdb_fold_persisted::placed_roots::FilteredFork {
            owner: child.0, digest: [0; 32], position: selection.position, time: rtdb_value::timestamp::Timestamp(selection.time_micros),
            filter_digest: rtdb_history::lineage::fork_filter_digest(&[4; 32], &selection.filter)?,
            sealed_filter: Bytes::from_static(b"fixture ciphertext"), parent_root: root_at(cap),
        })
    }).transpose()?;
    let root = rtdb_fold_persisted::placed_roots::ColdRoot::Fork(rtdb_fold_persisted::placed_roots::ForkRoot {
        parent: parent.0, at: cap.0, root: [0; 32], cut: rtdb_fold_persisted::placed_roots::ForkCut::Head, depth: 1, window: resolved,
        birth_time: rtdb_value::timestamp::Timestamp(0), filtered, shared: None,
    });
    let cold = rtdb_fold_persisted::placed_roots::ColdImage::of(&root, basis.clone())?;
    rtdb_fold_persisted::placed_roots::put_birth_root(objects, child.0, &cold).await?;
    Ok(ForkPoint { fork_root: cold.root, basis })
}

impl FakeWriter {
    fn seal_parked(&self, through: Lsn, chain: Digest32) -> Fut<'_, Versioned<Head>> {
        Box::pin(async move {
            let root = root_at(through);
            let version = self.seated.lock().1;
            self.log.heads.seal(&self.log.db, version, Next::Park { root, through, chain, last_masking: Lsn(0) }).await
                .map(Sealed::into_head).map_err(write_error)
        })
    }

    /// The seal of the batch holding the end its park recovered, from the capability while it holds it, else from the
    /// keepers.
    fn settled_head(&self, at: Lsn) -> Fut<'_, Option<SettledHead>> {
        Box::pin(async move {
            if at.0 == 0 { return Ok(None) }
            let segment = self.segment();
            let held = self.capability.lock().await.as_ref().and_then(|writer| writer.committed_seal_holding(at).ok());
            let seal = match held {
                Some(seal) => Some(seal),
                None => self.log.segments.seal_holding(&segment, at).await.ok(),
            };
            Ok(Some(SettledHead { position: at.0, frame: [at.0 as u8; 32], sealed: seal.map(|seal| rtdb_log::writer_seal::WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) }) }))
        })
    }

    fn segment(&self) -> SegmentRef { self.seated.lock().0.clone() }

    /// Fences the writer's segment and takes the end and chain digest a quorum of its keepers signed.
    async fn fenced(&self) -> Result<(Lsn, Digest32)> {
        let segment = self.segment();
        let certificate = self.log.maintenance.fence(&segment).await.map_err(write_error)?;
        match certificate.check(&segment, self.log.verifier.as_ref()) {
            Ok((end, chain, true)) => Ok((end, chain)),
            _ => Err(Anomaly::fault("rtdb/fence-certificate", "The fence's certificate does not hold a quorum")),
        }
    }

    /// A flush: one record appended after the segment's committed end, and a `Committed` checkpoint over the root cut
    /// through it, which storage keeps as the database's newest durable point.
    async fn flush(&self) -> Result<Checkpoint> {
        let held = self.capability.lock().await;
        let writer = held.as_ref().ok_or_else(|| log_error(Refusal::Fenced))?;
        let segment = self.segment();
        let query = self.log.segments.query(&segment).await.map_err(log_error)?;
        let at = Lsn(query.commit.0.saturating_add(1).max(segment.genesis.base.0));
        let appended = writer.append(at, vec![Record::plain(Bytes::from_static(b"flush"), [0; 32])]).await.map_err(write_error)?;
        let last_masking = self.log.segments.query(&segment).await.map_err(log_error)?.last_masking;
        let root = root_at(appended.end);
        let checkpoint = writer.checkpoint(appended.end, root_digest(&root), last_masking).map_err(log_error)?;
        self.roots.put(FetchedRoot {
            bytes: root.clone(), db: checkpoint.db.clone(), through: checkpoint.through, chain: checkpoint.chain,
            basis: RootBasis::Checkpoint(Box::new(checkpoint.clone())),
        });
        self.flushed.lock().insert(self.db, Flushed { checkpoint: checkpoint.clone(), root });
        Ok(checkpoint)
    }
}

impl SeatWriter for FakeWriter {
    fn fence_for_move(&self) -> Fut<'_, Lsn> {
        Box::pin(async move { Ok(self.fenced().await?.0) })
    }

    fn needs_reseal(&self) -> bool {
        self.capability.try_lock().is_ok_and(|held| held.as_ref().is_some_and(|writer| writer.needs_reseal()))
    }

    /// Rolls in place as storage does: only an unfenced segment, through the capability's own reseal.
    fn roll(&self) -> Fut<'_, Roll> {
        Box::pin(async move {
            let mut held = self.capability.lock().await;
            let Some(writer) = held.take() else { return Ok(Roll::NotDue) };
            if !writer.needs_reseal() {
                *held = Some(writer);
                return Ok(Roll::NotDue);
            }
            let segment = writer.segment().clone();
            if !self.log.segments.query(&segment).await.is_ok_and(|query| !query.fenced) {
                *held = Some(writer);
                return Ok(Roll::Fenced);
            }
            match writer.reseal(None).await {
                Ok(fresh) => {
                    let fresh_segment = fresh.segment().clone();
                    *held = Some(fresh);
                    let head = self.log.head().await.map_err(log_error)?;
                    let end = Lsn(fresh_segment.genesis.base.0.saturating_sub(1));
                    self.rolled.lock().push(end.0);
                    *self.seated.lock() = (fresh_segment, head.version);
                    Ok(Roll::InPlace(end))
                }
                Err(failed) => {
                    let lost = failed.writer.is_none();
                    *held = failed.writer;
                    if lost { Ok(Roll::Lost) } else { Err(write_error(failed.error)) }
                }
            }
        })
    }

    fn withdrawn(&self) -> bool { self.withdrawn.lock().contains(&self.segment().id) }

    fn withdraw(&self) -> Fut<'_, Option<Withdrawn>> {
        Box::pin(async move {
            Ok(self.capability.lock().await.take().map(|writer| Withdrawn { log: self.log.clone(), writer }))
        })
    }

    fn owed(&self) -> Fut<'_, Vec<Owed>> { let owed = self.owed.lock().clone(); ok(owed) }

    fn unflushed_bytes(&self) -> u64 { 0 }

    fn close(&self) -> Fut<'_, ()> { ok(()) }
}

impl ParkWriter for FakeWriter {
    fn prepare_park(&self) -> Fut<'_, PreparedPark<'_>> {
        Box::pin(async move {
            if self.refuse_park.load(Ordering::SeqCst) {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/park", "The writer's node stopped before it parked"));
            }
            // Logkeeper refuses the park's appends `Expired` once the segment is `D_SEG` old.
            if self.needs_reseal() {
                return Err(log_error(Refusal::Expired));
            }
            if self.suspended.flush_on_park.swap(false, Ordering::SeqCst) {
                self.flush().await?;
            }
            let (through, chain) = self.fenced().await?;
            Ok(PreparedPark {
                owed: self.owed.lock().clone(),
                settled_head: self.settled_head(through),
                seal: self.seal_parked(through, chain),
            })
        })
    }
}

impl ForkWriter for FakeWriter {
    /// The parent's window is the one its fold holds: the one last set, else the one it was born with.
    /// The parent writes throughout: a flush cuts the root the child inherits.
    fn fork_root(
        &self, child: Db, _from: ForkAt, window: ChildWindow, selection: Option<ForkSelection>,
        staging: Option<rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let set = *self.window.lock();
            let parent = if set.is_zero() {
                self.born.lock().get(&self.db).copied().unwrap_or(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW)
            } else {
                set
            };
            birth_window(window.of(parent))?;
            let from = self.flush().await?;
            let objects: Arc<dyn rtdb_unit_store::ObjectStore> = match staging {
                Some(staging) => rtdb_unit_store::ForkStagedObjectStore::new(Arc::clone(&self.objects) as Arc<dyn rtdb_unit_store::ObjectStore>, staging),
                None => Arc::clone(&self.objects) as Arc<dyn rtdb_unit_store::ObjectStore>,
            };
            born_child(objects.as_ref(), &self.born, self.db, child, parent, window, from, selection).await
        })
    }
}

impl RestoreWriter for FakeWriter {
    fn cut_time(&self, position: u64) -> Fut<'_, Option<i64>> { ok(cut_time_at(position)) }

    fn set_history_window(&self, window: Duration) -> Fut<'_, ()> {
        *self.window.lock() = window;
        ok(())
    }

    fn edit_census_register(&self, _: rtdb_format::census::CensusRegister) -> Fut<'_, ()> { ok(()) }

    fn restore_points(&self) -> Fut<'_, RestorePoints> {
        let history_window_secs = self.window.lock().as_secs();
        ok(RestorePoints {
            readable_floor: ReadableFloor { system_time_micros: 1, history_window_secs },
            restorable: RestorableRange { from_micros: 2, through_micros: 3 },
        })
    }
}

impl DisposalWriter for FakeWriter {
    fn reclaim(&self) -> Fut<'_, ()> { ok(()) }
}

impl SourceWriter for FakeWriter {
    fn bind_source(&self, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<rtdb_source_state::Cursor>) -> Fut<'_, u64> {
        let db = self.db;
        let applied = self.source_fold.lock().apply(db, self.writer, retry_key, |bound| {
            if source.kind.as_str() == UNREGISTERED_SOURCE_KIND {
                return Err(rtdb_tx::ingest::source_refusal(
                    rtdb_value::error::AnomalyCategory::Unsupported, "rtdb/source-kind",
                    format!("Source kind '{}' is not installed on this node", source.kind), rtdb_source_state::ApplyStatus::NotApplied,
                ));
            }
            bound.insert(db, BoundSource { source, cursor });
            Ok(())
        }, true);
        Box::pin(async move { applied })
    }

    fn unbind_source(&self, retry_key: Vec<u8>) -> Fut<'_, ()> {
        let db = self.db;
        let applied = self.source_fold.lock().apply(db, self.writer, retry_key, |bound| match bound.remove(&db) {
            Some(_) => Ok(()),
            None => Err(Anomaly::incorrect("rtdb/source-not-owner", "Only the database that bound the source runs it")),
        }, false);
        Box::pin(async move { applied.map(drop) })
    }
}

impl SuspensionWriter for FakeWriter {
    /// As storage reads: every record the double appends is erasure, but the one `non_erase_at` plants, and a reading
    /// fails while `unavailable` is set.
    fn read_suspended(&self, to: rtdb_writer::ReadTo, retry_from: Option<u64>) -> Fut<'_, Option<rtdb_writer::SegmentReading>> {
        use rtdb_writer::SegmentReading;
        Box::pin(async move {
            let WriterAdmission::Suspended { fence: Some(fence), .. } = self.admission else { return Ok(None) };
            let readable_from = self.suspended.readable_from.load(Ordering::SeqCst);
            let from = retry_from.unwrap_or_else(|| (*self.read_from.lock()).max(readable_from)).max(fence.position);
            let end = match to {
                rtdb_writer::ReadTo::Rolled => match self.rolled.lock().last().copied().filter(|end| *end > from) {
                    Some(end) => end,
                    None => return Ok(None),
                },
                rtdb_writer::ReadTo::Head => self.log.segments.query(&self.segment()).await.map_err(log_error)?.commit.0.max(from),
            };
            let planted = self.suspended.non_erase_at.lock().filter(|at| (from + 1..=end).contains(at));
            let reading = match planted {
                _ if from < readable_from || self.suspended.unavailable.load(Ordering::SeqCst) => {
                    if self.suspended.within_margin.load(Ordering::SeqCst) {
                        self.suspended.late_incidents.fetch_add(1, Ordering::SeqCst);
                    }
                    SegmentReading::Unread { from, end, erase_by: Some(rtdb_value::timestamp::Timestamp(0)) }
                }
                Some(position) => SegmentReading::NonErase { from, end, position },
                None => SegmentReading::Erasure { from, end },
            };
            self.suspended.readings.lock().entry(self.db).or_default().push(reading);
            Ok(Some(reading))
        })
    }

    fn release_segments(&self, through: u64) -> Fut<'_, ()> {
        let mut from = self.read_from.lock();
        *from = (*from).max(through);
        let mut read = self.suspended.read_through.lock();
        let entry = read.entry(self.db).or_default();
        *entry = (*entry).max(through);
        ok(())
    }
}

#[derive(Default)]
pub struct FakeStorage {
    /// What every database's fold owes: shared with its writers, as storage's `due()` reads the folded head.
    pub(crate) owed: Arc<Mutex<Vec<Owed>>>,
    /// The history window every database's fold holds.
    pub(crate) window: Arc<Mutex<Duration>>,
    /// Each database's birth window: the one its `Cold{Empty}` or `ForkRoot` names.
    pub(crate) born: Arc<Mutex<HashMap<Db, Duration>>>,
    /// The first node's log for fake storage helpers.
    pub(crate) heads: Mutex<Option<PoolLog>>,
    pub(crate) refuse_close: AtomicBool,
    /// Each fork edge closed, `(parent, child)`.
    pub(crate) closed_edges: Mutex<Vec<(Db, Db)>>,
    /// Each database whose root objects a `collect` timer retired.
    pub(crate) collected: Mutex<Vec<Db>>,
    /// Each database a `dispose` timer disposed.
    pub disposed: Mutex<Vec<Db>>,
    /// What each database's source poll answers; a database absent here runs no source.
    /// The segments whose writer an adapter handoff withdrew.
    pub(crate) withdrawn: Arc<Mutex<Vec<SegmentId>>>,
    /// Each declared loss's successor `D′` a root was cut for.
    pub successors: Mutex<Vec<Db>>,
    /// Each database's newest flushed checkpoint, which its writers cut.
    flushed: Arc<Mutex<HashMap<Db, Flushed>>>,
    /// Where birth roots, birth records and lineage manifests live, written through storage's own functions: what a
    /// never-flushed database's loss reads and writes.
    pub(crate) objects: Arc<rtdb_store::memory::MemoryStore>,
    /// The root objects storage writes, which every node's log fetches checkpoint roots from.
    roots: Arc<FakeRoots>,
    /// What every database's fold holds of its source, which its writers bind and unbind.
    pub source_fold: Arc<Mutex<SourceFold>>,
    /// Set while every writer's park fails.
    pub refuse_park: Arc<AtomicBool>,
    /// What every suspended writer's readings find.
    pub suspended: Arc<SuspendedReads>,
    /// What the writer each database last opened admits, as the wake read its suspension register.
    pub admissions: Mutex<HashMap<Db, WriterAdmission>>,
    restores: Mutex<HashMap<(Db, [u8; 32]), RecordedRestore>>,
}

pub(crate) const LOSS: &str = "loss:";

/// A parked segment its parker did not drop, which a woken writer holds as its tail, as storage's `parked_undropped`
/// finds it: the end below its first record, and its end.
#[derive(Clone, Copy, Debug)]
struct HeldTail {
    floor: u64,
    end: u64,
}

async fn held_tail(log: &DatabaseLog, won: &Head) -> Option<HeldTail> {
    let woken = won.segment()?;
    let Predecessor::Checkpoint(checkpoint) = &woken.genesis.predecessor else { return None };
    let (CheckpointEvidence::Sealed { genesis, .. } | CheckpointEvidence::Committed { genesis, .. }) = &checkpoint.evidence;
    let segment = log.segments.genesis(genesis.id(), &genesis.members).await.ok()?;
    if matches!(log.segments.read(&segment, segment.genesis.base, 1).await, Err(Refusal::Punctured)) { return None; }
    Some(HeldTail { floor: segment.genesis.base.0.saturating_sub(1), end: checkpoint.through.0 })
}

impl FakeStorage {
    pub async fn stored_birth(&self, db: Db) -> Result<rtdb_fold_persisted::placed_roots::ColdRoot> {
        rtdb_fold_persisted::placed_roots::object_at(self.objects.as_ref(), db.0, Lsn(0)).await?.decode()
    }

    pub fn lifecycle_ports(self: &Arc<Self>) -> LifecycleStorage {
        LifecycleStorage {
            birth: self.clone(), seat: self.clone(), parked: self.clone(),
            forks: self.clone(), restore: self.clone(), loss: self.clone(), disposal: self.clone(),
            fork_seals: None,
        }
    }

    fn writer(&self, db: Db, log: DatabaseLog, won: &Versioned<Head>, capability: Box<dyn LogWriter>, tail: Option<HeldTail>) -> Arc<WriterPorts> {
        let segment = won.value.segment().expect("opened on a head that is not Hot");
        let writer = Arc::new(FakeWriter {
            log, capability: tokio::sync::Mutex::new(Some(capability)), db, seated: Mutex::new((segment, won.version)), owed: Arc::clone(&self.owed),
            window: Arc::clone(&self.window), born: Arc::clone(&self.born),
            withdrawn: Arc::clone(&self.withdrawn), flushed: Arc::clone(&self.flushed), objects: Arc::clone(&self.objects),
            roots: Arc::clone(&self.roots),
            source_fold: Arc::clone(&self.source_fold), refuse_park: Arc::clone(&self.refuse_park),
            admission: self.admissions.lock().get(&db).copied().unwrap_or(WriterAdmission::Serving { retired_through: 0 }),
            rolled: Mutex::new(tail.map(|tail| tail.end).into_iter().collect()),
            read_from: Mutex::new(tail.map_or_else(|| won.value.segment().map_or(0, |segment| segment.genesis.base.0.saturating_sub(1)), |tail| tail.floor)),
            suspended: Arc::clone(&self.suspended),
            writer: match &won.value { Head::Hot { writer, .. } => *writer, _ => unreachable!("opened on a head that is not Hot") },
        });
        Arc::new(WriterPorts {
            seat: writer.clone(), park: writer.clone(), forks: writer.clone(), restore: writer.clone(),
            disposal: writer.clone(), source: writer.clone(), suspension: writer,
        })
    }

    /// `db`'s newest checkpoint: a writer's flush, the one its head's basis carries (a park or an end), or the one a
    /// `Hot` head's genesis continues, whichever reaches furthest.
    async fn newest(&self, db: Db) -> Result<Option<Flushed>> {
        let heads = self.heads.lock().clone();
        let mut found = self.flushed.lock().get(&db).cloned();
        let head = match heads {
            Some(heads) => match heads.database(db.0).head().await {
                Ok(read) => Some(read.value),
                Err(Refusal::NotFound) => None,
                Err(error) => return Err(log_error(error)),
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

async fn restore_end(log: &DatabaseLog, head: &Head) -> Result<u64> {
    match head.segment() {
        Some(segment) => Ok(log.segments.query(&segment).await.map_err(log_error)?.commit.0.max(head.recorded().0)),
        None => Ok(head.recorded().0),
    }
}

impl BirthStorage for FakeStorage {
    fn empty_root(&self, db: Db, window: Duration, census: rtdb_format::census::CensusRegister) -> Fut<'_, Bytes> {
        let window = birth_window(window);
        if let Ok(window) = window { self.born.lock().insert(db, window); }
        Box::pin(async move {
            let cold = rtdb_fold_persisted::placed_roots::ColdImage::empty_birth(window?, census)?;
            rtdb_fold_persisted::placed_roots::put_birth_root(self.objects.as_ref(), db.0, &cold).await?;
            Ok(cold.root)
        })
    }

    fn born(&self, db: Db) -> Fut<'_, bool> {
        let born = self.born.lock().contains_key(&db);
        ok(born)
    }

    fn birth_origin(&self, _db: Db) -> Fut<'_, Option<rtdb_log::scoped_head::BirthOrigin>> { ok(None) }

    fn birth_cut(&self, _db: Db) -> Fut<'_, SurvivingCut> { ok(ROOT_CUT) }
}

impl SeatStorage for FakeStorage {
    fn open_writer(
        &self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, previous: Head, admission: WriterAdmission,
    ) -> Fut<'_, Arc<WriterPorts>> {
        self.admissions.lock().insert(db, admission);
        Box::pin(async move {
            let tail = held_tail(&log, &won.value).await;
            if let Some(cold) = rtdb_fold_persisted::placed_roots::ColdImage::of_cold_head(&previous) {
                use rtdb_fold_persisted::placed_roots::ColdRoot;
                use rtdb_history::lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth, LossStart};
                use rtdb_log::frame_header::{FrameHeader, FrameOpening};
                use rtdb_value::{coord::{Cut as Basis, TimedCut, WriterEpoch}, timestamp::Timestamp};
                let birth = match cold.decode()? {
                    ColdRoot::Fork(root) => {
                        let selected = root.filtered_child(root.parent, db.0);
                        let position = selected.map_or(root.at, |image| image.position);
                        let point = ForkPoint {
                            cut: TimedCut {
                                basis: Basis::new(root.parent.into_bytes(), position),
                                system_time: selected.map(|image| image.time)
                                    .or_else(|| cut_time_at(position).map(Timestamp)).unwrap_or(Timestamp::MIN),
                            },
                            filter: selected.map(|image| image.filter_digest.into()),
                        };
                        let origin = match root.cut {
                            rtdb_fold_persisted::placed_roots::ForkCut::DeclaredLoss { lost } =>
                                ForkOrigin::SucceedsLoss { lost: lost.into(), start: LossStart::At(point) },
                            _ => ForkOrigin::Branch { from: point },
                        };
                        Some(Birth::Forked(ForkedBirth::new(db.0.into(), origin)?))
                    }
                    ColdRoot::Empty { lost: None, .. }
                        if matches!(writer.segment().genesis.predecessor, logkeeper_contract::Predecessor::Empty) => Some(Birth::Created {
                        database: db.0.into(), writer_epoch: WriterEpoch(won.version.0),
                    }),
                    _ => None,
                };
                if let Some(birth) = birth {
                    let opening = FrameOpening { header: FrameHeader::Genesis {
                        birth, coordinates: Default::default(), digest: [3; 32],
                    }, record_leaf: [7; 32] };
                    let commit = opening.commitment()?;
                    let bytes = rtdb_log::segment_log::commitment::StoredFrame { opening, ciphertext: b"fixture ciphertext" }.encode()?;
                    let at = writer.segment().genesis.base;
                    writer.append(at, vec![Record::plain(bytes, commit)]).await.map_err(write_error)?;
                    if let Some(registers) = &log.scoped_heads
                        && registers.birth(&log.db).await.map_err(log_error)?.is_none()
                    {
                        let sealed = rtdb_log::sealed_frame::SealedBirth::from_batch(log.frame_batch(writer.segment(), at).await?)?;
                        registers.publish_birth(&sealed).await.map_err(log_error)?;
                    }
                }
            }
            Ok(self.writer(db, log, &won, writer, tail))
        })
    }

    /// The capability reseals itself, handing over no checkpoint; a fresh writer opens on the head it installed.
    fn reseal_writer(&self, db: Db, withdrawn: Withdrawn, admission: WriterAdmission) -> Fut<'_, (HeadVersion, Arc<WriterPorts>)> {
        self.admissions.lock().insert(db, admission);
        Box::pin(async move {
            let Withdrawn { log, writer } = withdrawn;
            let writer = writer.reseal(None).await.map_err(|failed| write_error(failed.error))?;
            let won = log.head().await.map_err(log_error)?;
            Ok((won.version, self.writer(db, log, &won, writer, None)))
        })
    }
}

impl ParkedStorage for FakeStorage {
    fn cold_cut_time(&self, _db: Db, position: u64) -> Fut<'_, Option<i64>> { ok(cut_time_at(position)) }

    fn puncture_parked_records<'a>(
        &'a self, _: &'a DatabaseLog, _: &'a SegmentRef, _: &'a logkeeper_contract::Checkpoint,
    ) -> Fut<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}

impl ForkStorage for FakeStorage {
    fn staging(&self, child: Db) -> Result<rtdb_store::fork_upload::staging::ForkStaging> {
        let registers = rtdb_store::register::RegisterStore::new(self.objects.clone());
        rtdb_store::fork_upload::staging::ForkStaging::new(&registers, "fixture", child)
    }

    fn drain_staging(&self, child: Db, attempt: uuid::Uuid) -> Fut<'_, ()> {
        Box::pin(async move { self.staging(child)?.drain(attempt, self.objects.as_ref()).await })
    }

    /// A parked parent forks from its newest checkpoint; one that never flushed has none to fork from.
    fn cold_fork_root(
        &self, parent: Db, child: Db, _at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>,
        staging: Option<rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let parent_window = self.born.lock().get(&parent).copied().unwrap_or(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW);
            birth_window(window.of(parent_window))?;
            let Some(from) = self.newest(parent).await? else {
                return Err(Anomaly::unsupported("rtdb/fork-unrooted", format!("{parent} has no root of its own to fork from")));
            };
            let objects: Arc<dyn rtdb_unit_store::ObjectStore> = match staging {
                Some(staging) => rtdb_unit_store::ForkStagedObjectStore::new(Arc::clone(&self.objects) as Arc<dyn rtdb_unit_store::ObjectStore>, staging),
                None => Arc::clone(&self.objects) as Arc<dyn rtdb_unit_store::ObjectStore>,
            };
            born_child(objects.as_ref(), &self.born, parent, child, parent_window, window, from.checkpoint, selection).await
        })
    }

    fn prepared_filtered_fork<'a>(&'a self, parent: Db, child: Db, selection: &'a ForkSelection) -> Fut<'a, Option<ForkPoint>> {
        Box::pin(async move {
            use rtdb_fold_persisted::placed_roots::{ColdRoot, birth_object};
            let Some(birth) = birth_object(self.objects.as_ref(), child.0).await? else { return Ok(None); };
            let filter_digest = rtdb_history::lineage::fork_filter_digest(&[4; 32], &selection.filter)?;
            if matches!(birth.decode()?, ColdRoot::Fork(fork) if fork.parent == parent.0
                && fork.filtered.as_ref().is_some_and(|image| image.owner == child.0 && image.position == selection.position
                    && image.time.0 == selection.time_micros && image.filter_digest == filter_digest))
            {
                return Ok(Some(ForkPoint { fork_root: birth.root, basis: birth.basis }));
            }
            Err(Anomaly::new(AnomalyCategory::Forbidden, rtdb_cell::decide::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"))
        })
    }

    fn child_birth(&self, parent: Db, child: Db) -> Fut<'_, ChildBirth> {
        Box::pin(async move { rtdb_unit_store::crypt::lineage::child_birth(self.objects.as_ref(), parent.0, child.0).await })
    }

    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> {
        if self.refuse_close.load(Ordering::SeqCst) {
            return Box::pin(async { Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/storage-unavailable", "edge close refused")) });
        }
        self.closed_edges.lock().push((parent, child));
        ok(())
    }
}

impl RestoreStorage for FakeStorage {
    fn resolve_restore_time(&self, log: DatabaseLog, head: Versioned<Head>, as_of_micros: i64) -> Fut<'_, TerminalCut> {
        Box::pin(async move {
            let end = restore_end(&log, &head.value).await?;
            let position = (as_of_micros.max(0) as u64 / 100).min(end);
            Ok(TerminalCut { position, time_micros: cut_time_at(position) })
        })
    }

    fn recorded_restore(&self, db: Db, retry: [u8; 32]) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move { Ok(self.restores.lock().get(&(db, retry)).cloned()) })
    }

    fn check_restore(&self, log: DatabaseLog, head: Versioned<Head>, to: TerminalCut) -> Fut<'_, RestoreCheck> {
        Box::pin(async move {
            let end = restore_end(&log, &head.value).await?;
            if to.position > end {
                return Err(Anomaly::new(AnomalyCategory::NotFound, rtdb_value::error::CUT_UNSEALABLE, "No committed frame at the restore cut"));
            }
            let surviving = self.restores.lock().iter().find(|((db, _), recorded)| db.0 == log.database() && recorded.restore.at == end)
                .map_or(end, |(_, recorded)| recorded.restore.position);
            Ok(if to.position == surviving || to.position == end { RestoreCheck::AtHead } else { RestoreCheck::Rewind })
        })
    }

    fn cold_restore(
        &self, db: Db, log: DatabaseLog, to: TerminalCut, expected: HeadVersion, mut scope_change: RestoreScopeChange,
    ) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move {
            let retry = (db, scope_change.retry_digest);
            if let Some(recorded) = self.restores.lock().get(&retry).cloned() {
                return Ok(Some(recorded));
            }
            let before = log.head().await.map_err(log_error)?;
            let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = before.value else { panic!("restore of a cold head") };
            if to.position == through.0 { return Ok(None); }
            let at = Lsn(through.0 + 1);
            scope_change.cut_time_micros = cut_time_at(to.position);
            scope_change.proof = Some(if to.position > 0 {
                let position = Lsn(to.position);
                let segment = log.segment_holding(position).await.map_err(log_error)?.expect("the surviving segment");
                let seal = log.segments.seal_holding(&segment, position).await.map_err(log_error)?;
                let page = log.segments.read(&segment, position, 1).await.map_err(log_error)?;
                RestoreCutProof::Exact(RestoredCutSeal {
                    frame_digest: rtdb_fold_core::digest::stored_frame_digest(&page.records[0].1.bytes),
                    sealed: WriterSeal { genesis: segment.genesis, seal: Some(seal) }.bytes().unwrap(),
                })
            } else { RestoreCutProof::Genesis });
            let cap = scope_change.cut_time_micros.map_or(rtdb_value::timestamp::Timestamp::MIN, rtdb_value::timestamp::Timestamp);
            let root = root_digest(&root_at(through));
            let previous_marker = self.restores.lock().iter()
                .filter(|((stored, _), _)| *stored == db)
                .map(|(_, recorded)| recorded.restore.at)
                .max();
            let restored_section = rtdb_history::lineage::Restored {
                position: rtdb_value::coord::Version(to.position), cap: cap.0, at: rtdb_value::coord::Lsn(through.0), root, kept: None, scope_change: Some(scope_change.clone()),
                previous_marker: previous_marker.map(rtdb_value::coord::Version),
            };
            let census_section = rtdb_fold_persisted::sections::CensusSnapshot {
                entries: vec![rtdb_fold_persisted::sections::PersistedCensus {
                    shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [0; 32],
                }],
            };
            let entry = rtdb_history::Entry::new(vec![
                rtdb_format::schema::Framed::encode(&restored_section)?.into_untyped(),
                rtdb_format::schema::Framed::encode(&census_section)?.into_untyped(),
            ])?;
            let bytes = rtdb_format::schema::Schema::encode(&entry)?;
            let cap_time_micros = (to.position > 0).then_some(scope_change.cut_time_micros).flatten();
            let record_salt = [0x99; 32];
            let restore_opening = rtdb_log::frame_header::RestoredRecordOpening {
                fields: rtdb_log::frame_header::RestoredControlFields {
                    marker_position: at.0,
                    cap_position: to.position,
                    cap_time_micros,
                    previous_marker,
                    restore_time_micros: cap_time_micros,
                },
                salt: rtdb_log::frame_header::restore_open_salt(&record_salt),
            };
            let frame_opening = rtdb_log::frame_header::FrameOpening {
                header: rtdb_log::frame_header::FrameHeader::Continuing(rtdb_log::frame_header::ContinuingHeader {
                    time: rtdb_log::frame_header::ContinuingTime::Untimed,
                    coordinates: Default::default(),
                    digest: rtdb_log::frame_header::hiding_digest(&record_salt, &bytes),
                    restore_digest: Some(restore_opening.digest()?),
                }),
                record_leaf: rtdb_log::frame_header::record_leaf(&record_salt, &bytes),
            };
            let commit = frame_opening.commitment()?;
            let stored_bytes = rtdb_log::segment_log::commitment::StoredFrame {
                opening: frame_opening.clone(),
                ciphertext: &bytes,
            }.encode()?;
            let frame_digest = frame_opening.header.digest();
            let (hot, writer) = log.heads.seal(&log.db, expected, Next::Hot { checkpoint: None }).await.map_err(write_error)?.into_parts();
            let writer = writer.expect("the restore's writer");
            assert_eq!(hot.version.0, scope_change.successor_epoch);
            let segment = writer.segment().clone();
            let appended = writer.append(at, vec![Record::masking(stored_bytes, commit)]).await.map_err(write_error)?;
            let seal = log.segments.seal_holding(&segment, at).await.map_err(log_error)?;
            let marker_seal = WriterSeal { genesis: segment.genesis, seal: Some(seal) };
            let batch = rtdb_log::sealed_frame::SealedFrames::open(marker_seal.clone(), vec![frame_opening])?;
            let [frame_proof] = <[rtdb_log::sealed_frame::FrameProof; 1]>::try_from(batch.frames)
                .map_err(|_| rtdb_log::seal_pack::malformed())?;
            let last_restore = rtdb_log::sealed_frame::SealedRestore {
                sealed: marker_seal.clone(),
                frame: frame_proof,
                opening: restore_opening,
            };
            let recorded = RecordedRestore {
                restore: Restore { position: to.position, cap, at: at.0, through: through.0, root, kept: None, scope_change: Some(scope_change), previous_marker },
                marker: RestoredCutSeal { frame_digest, sealed: marker_seal.bytes().unwrap() },
                sealed_restore: last_restore.encode()?,
            };
            self.restores.lock().insert(retry, recorded.clone());
            log.heads.seal(&log.db, hot.version, Next::Park { root: root_at(at), through: at, chain: appended.chain, last_masking: at })
                .await.map_err(write_error)?;
            if let Some(registers) = &log.scoped_heads {
                registers.publish_last_restore(&log.db, &last_restore).await.map_err(log_error)?;
            }
            Ok(Some(recorded))
        })
    }
}

impl LossStorage for FakeStorage {
    fn loss_birth(&self, db: Db, image: &logkeeper_contract::ColdImage) -> Result<Option<rtdb_history::lineage::ForkedBirth>> {
        use rtdb_fold_persisted::placed_roots::{ColdRoot, ForkCut};
        use rtdb_history::lineage::{ForkOrigin, ForkPoint as HistoryForkPoint, ForkedBirth, LossStart};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        if let Ok(root) = ColdRoot::decode(&image.root) {
            return match root {
                ColdRoot::Empty { lost: Some(lost), .. } => Ok(Some(ForkedBirth::new(
                    db.0.into(),
                    ForkOrigin::SucceedsLoss { lost: lost.into(), start: LossStart::Empty },
                )?)),
                ColdRoot::Fork(fork) => match fork.cut {
                    ForkCut::DeclaredLoss { lost } => {
                        let point = HistoryForkPoint {
                            cut: TimedCut {
                                basis: Cut::new(fork.parent.into_bytes(), fork.at),
                                system_time: fork.as_of().unwrap_or(Timestamp::MIN),
                            },
                            filter: None,
                        };
                        Ok(Some(ForkedBirth::new(
                            db.0.into(),
                            ForkOrigin::SucceedsLoss { lost: lost.into(), start: LossStart::At(point) },
                        )?))
                    }
                    _ => Ok(None),
                },
                ColdRoot::Empty { lost: None, .. } | ColdRoot::Root(_) => Ok(None),
            };
        }
        let Some(lost) = std::str::from_utf8(&image.root).ok()
            .and_then(|root| root.strip_prefix(LOSS))
            .and_then(|parent| uuid::Uuid::try_parse(parent).ok())
        else {
            return Ok(None);
        };
        let start = match &image.basis {
            RootBasis::Empty => LossStart::Empty,
            RootBasis::Fork { parent, cap } => LossStart::At(HistoryForkPoint {
                cut: TimedCut {
                    basis: Cut::new(rtdb_log::log_address::database(&parent.db).into_bytes(), cap.0),
                    system_time: Timestamp::MIN,
                },
                filter: None,
            }),
            _ => LossStart::At(HistoryForkPoint {
                cut: TimedCut { basis: Cut::new(lost.into_bytes(), image.cut.through.0), system_time: Timestamp::MIN },
                filter: None,
            }),
        };
        Ok(Some(ForkedBirth::new(db.0.into(), ForkOrigin::SucceedsLoss { lost: lost.into(), start })?))
    }

    /// The newest checkpoint, else the birth basis and birth root, as storage's `durable_point` reads them.
    fn durable(&self, db: Db) -> Fut<'_, Option<Durable>> {
        Box::pin(async move {
            if let Some(flushed) = self.newest(db).await? {
                return Ok(Some(Durable { point: DurablePoint::Checkpoint(Box::new(flushed.checkpoint)), root: flushed.root }));
            }
            Ok(rtdb_fold_persisted::placed_roots::durable_point(self.objects.as_ref(), db.0).await?.map(|(point, root)| Durable { point, root }))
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
            let (cold, basis) = rtdb_fold_persisted::placed_roots::put_unflushed_loss_successor(
                self.objects.as_ref(), lost.0, successor.0, rtdb_value::timestamp::Timestamp(0),
            ).await?;
            Ok(ForkPoint { fork_root: cold.root, basis })
        })
    }
}

impl DisposalStorage for FakeStorage {
    fn dispose(&self, ended: rtdb_store::directory::log_ended::LogEnded) -> Fut<'_, Option<Millis>> {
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
}

// -------------------------------------------------------------------------------------------------
// Logs

/// What a [`Hooked`] log does to each head it reads back.
type Forge = Arc<dyn Fn(Head) -> Head + Send + Sync>;

/// What a [`Hooked`] log runs before its next seal.
type LogHook = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

/// How long the test register's keepers wait on a silent writer.
pub(crate) const QUIET: Duration = Duration::from_millis(100);

/// The hooks of one node's log, set by a test and shared by every pool's handle of it: a hook run before its next seal,
/// to interleave another node's act or observe what was durable when the CAS was issued; a forge of every head it
/// reads back, as a writer of the register could, whose CAS never inspects the value it installs; and faults queued
/// per call (`logkeeper_testkit::LogCall`).
#[derive(Default)]
struct Hooks {
    before_seal: Mutex<Option<LogHook>>,
    after_seal: Mutex<Option<LogHook>>,
    after_head: Mutex<Option<LogHook>>,
    forge: Mutex<Option<Forge>>,
    faults: Mutex<HashMap<LogCall, std::collections::VecDeque<WriteError>>>,
}

impl Hooks {
    fn fault(&self, call: LogCall) -> Option<WriteError> { self.faults.lock().get_mut(&call)?.pop_front() }

    /// A queued fault of a read, as its refusal: an unknown outcome reads as no quorum answering.
    fn refusal(&self, call: LogCall) -> Option<Refusal> {
        self.fault(call).map(|error| match error {
            WriteError::Definite(refusal) => refusal,
            WriteError::Unknown(_) => Refusal::Unreachable,
        })
    }
}

/// One cell's head register and keepers, as Logkeeper's reference log keeps them: the world every node's handle of it
/// shares, with its fault hooks.
#[derive(Clone)]
pub struct SharedLog(Arc<std::sync::Mutex<MemoryLogWorld>>);

impl Default for SharedLog {
    fn default() -> Self { Self(MemoryLog::world(QUIET)) }
}

impl SharedLog {
    /// The world, for its fault hooks and its keepers' clocks.
    pub fn world(&self) -> std::sync::MutexGuard<'_, MemoryLogWorld> { self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) }

    /// The verifier of the world's keepers, as the cell CA's.
    pub fn verifier(&self) -> Arc<dyn IdentityVerifier> { self.world().identities() }

    /// The log of the node writing under `me`, bound to a pool and to its storage's root objects by [`node`].
    pub fn as_writer(&self, me: KeyDigest) -> TestLog { TestLog { world: self.clone(), me, hooks: Arc::default() } }

    /// A bare handle of `pool` under `me`, fetching no root: for a test's own calls outside any node.
    pub fn handle(&self, me: KeyDigest, pool: &Pool) -> MemoryLog {
        MemoryLog::handle(&self.0, me, LogNode(u128::from(me[0])), test_cell(), pool_id(pool).expect("pool"), Arc::new(logkeeper_contract::NoRoots))
    }

    pub fn silence(&self, writer: KeyDigest) { self.world().silence(writer) }
    pub fn lose_quorum(&self, segment: SegmentId) { self.world().lose_quorum(segment) }
    pub fn lose_member(&self, segment: SegmentId) { self.world().lose_member(segment) }
    pub fn expire(&self, segment: SegmentId) { self.world().expire(segment) }
    pub fn set_time(&self, micros: i64) { self.world().set_time(micros) }
    pub fn short_fence(&self, segment: SegmentId, replies: usize) { self.world().short_fence(segment, replies) }
    pub fn accept_on_minority(&self, segment: SegmentId, record: Record) { self.world().accept_on_minority(segment, record) }
    pub fn holds_key(&self, segment: SegmentId) -> bool { self.world().holds_key(segment) }
    pub fn skew(&self, keeper: logkeeper_contract::KeeperId, micros: i64) { self.world().skew(keeper, micros) }

    /// A second, empty register whose keepers the same cell CA issued: each one's verifier admits the other's
    /// certificates, as two pools of one cell.
    pub fn sharing(&self) -> Self { Self(MemoryLog::world_sharing(QUIET, self.world().identities())) }
}

pub(crate) fn test_cell() -> CellId { CellId::new("c").expect("a cell name") }

/// A node's log before [`node`] binds it to a pool: its world, its key, and its hooks.
#[derive(Clone)]
pub struct TestLog {
    world: SharedLog,
    me: KeyDigest,
    hooks: Arc<Hooks>,
}

impl TestLog {
    /// Runs `hook` before this log's next seal.
    pub fn before_seal(&self, hook: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        *self.hooks.before_seal.lock() = Some(Box::new(hook));
    }

    /// Runs `hook` after this log's next successful seal.
    pub fn after_seal(&self, hook: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        *self.hooks.after_seal.lock() = Some(Box::new(hook));
    }

    /// Runs `hook` after this log reads its next head and before it returns the observed value.
    pub fn after_head(&self, hook: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        *self.hooks.after_head.lock() = Some(Box::new(hook));
    }

    /// Alters every head this log reads back.
    pub fn forge(&self, forge: impl Fn(Head) -> Head + Send + Sync + 'static) { *self.hooks.forge.lock() = Some(Arc::new(forge)); }

    /// Fails this log's next `call` with `error`.
    pub fn inject(&self, call: LogCall, error: WriteError) { self.hooks.faults.lock().entry(call).or_default().push_back(error); }

    /// `pool`'s log as a node over `storage` holds it, outside any node: for a runner or a reader a test builds.
    pub fn pool_log(&self, pool: &Pool, storage: &FakeStorage) -> PoolLog { self.bind(pool, &storage.roots).0 }

    /// `pool`'s log, fetching checkpoint roots from `roots` and writing there the root of each `Cold` or `End` head it
    /// installs, as the storage that installed it does.
    fn bind(&self, pool: &Pool, roots: &Arc<FakeRoots>) -> (PoolLog, Arc<MemoryLog>) {
        let scope = Scope { cell: test_cell(), pool: pool_id(pool).expect("pool") };
        let handle = Arc::new(MemoryLog::handle(
            &self.world.0, self.me, LogNode(u128::from(self.me[0])), scope.cell.clone(), scope.pool.clone(),
            Arc::clone(roots) as Arc<dyn RootFetch>,
        ));
        let hooked = Hooked { inner: Arc::clone(&handle), hooks: Arc::clone(&self.hooks), roots: Arc::clone(roots) };
        (PoolLog::new(Arc::new(hooked), self.world.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, scope), handle)
    }
}

/// A node's handle with its [`Hooks`].
struct Hooked {
    inner: Arc<MemoryLog>,
    hooks: Arc<Hooks>,
    roots: Arc<FakeRoots>,
}

impl Hooked {
    /// Writes `installed`'s root, as the storage that installed it does.
    fn installed(&self, db: &DbRef, installed: &Versioned<Head>) { self.roots.head(db.clone(), &installed.value) }
}

impl Heads for Hooked {
    fn birth<'a>(&'a self, db: &'a DbRef, birth: logkeeper_contract::Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(async move {
            if let Some(error) = self.hooks.fault(LogCall::Birth) { return Err(error) }
            let born = self.inner.birth(db, birth).await?;
            self.installed(db, &born);
            Ok(born)
        })
    }

    fn retire_unborn(&self, order: logkeeper_contract::RetireUnborn) -> BoxFuture<'_, WriteResult<logkeeper_contract::RetireUnbornOutcome>> {
        self.inner.retire_unborn(order)
    }

    fn seal<'a>(&'a self, db: &'a DbRef, expected: HeadVersion, next: Next) -> BoxFuture<'a, WriteResult<Sealed>> {
        let hook = self.hooks.before_seal.lock().take();
        Box::pin(async move {
            if let Some(hook) = hook { hook().await; }
            if let Some(error) = self.hooks.fault(LogCall::Seal) { return Err(error) }
            let sealed = Heads::seal(&*self.inner, db, expected, next).await?;
            self.installed(db, sealed.head());
            let hook = self.hooks.after_seal.lock().take();
            if let Some(hook) = hook { hook().await; }
            Ok(sealed)
        })
    }

    fn set_annex<'a>(&'a self, db: &'a DbRef, expected: HeadVersion, annex: Bytes) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.inner.set_annex(db, expected, annex)
    }
}

impl HeadReads for Hooked {
    fn head<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> {
        let forge = self.hooks.forge.lock().clone();
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Head) { return Err(refusal) }
            let mut read = HeadReads::head(&*self.inner, db).await?;
            if let (Some(forge), Some(read)) = (forge, read.as_mut()) { read.value = forge(read.value.clone()); }
            let hook = self.hooks.after_head.lock().take();
            if let Some(hook) = hook { hook().await; }
            Ok(read)
        })
    }
    fn fresh<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Fresh>> { HeadReads::fresh(&*self.inner, db) }
    fn feed<'a>(&'a self, db: &'a DbRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<logkeeper_contract::Feed>> {
        Box::pin(logkeeper_contract::feed_via(self, self, db, from, max))
    }
}

impl SegmentReads for Hooked {
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Query>> { SegmentReads::query(&*self.inner, segment) }
    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Page>> {
        SegmentReads::read(&*self.inner, segment, from, max)
    }
    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<SegmentRef>>> {
        SegmentReads::predecessor(&*self.inner, segment)
    }
    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, ReadResult<SegmentRef>> {
        SegmentReads::genesis(&*self.inner, segment, members)
    }
    fn latest_seal<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<BatchSeal>>> {
        SegmentReads::latest_seal(&*self.inner, segment)
    }
    fn plain_batch<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<logkeeper_contract::PlainBatch>> {
        SegmentReads::plain_batch(&*self.inner, segment, at)
    }

    fn seals_after<'a>(&'a self, segment: &'a SegmentRef, after: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Vec<BatchSeal>>> {
        SegmentReads::seals_after(&*self.inner, segment, after, max)
    }
    fn seal_holding<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<BatchSeal>> {
        SegmentReads::seal_holding(&*self.inner, segment, at)
    }
    fn recovery_bound<'a>(&'a self, segment: &'a SegmentRef, held: &'a BatchSeal)
        -> BoxFuture<'a, ReadResult<logkeeper_contract::RecoveryBound>>
    {
        SegmentReads::recovery_bound(&*self.inner, segment, held)
    }
}

impl Maintenance for Hooked {
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, WriteResult<FenceCertificate>> {
        Box::pin(async move {
            if let Some(error) = self.hooks.fault(LogCall::Fence) { return Err(error) }
            Maintenance::fence(&*self.inner, segment).await
        })
    }
    fn trim<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a Checkpoint) -> BoxFuture<'a, WriteResult<()>> {
        Maintenance::trim(&*self.inner, segment, coverage)
    }
    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a Checkpoint) -> BoxFuture<'a, WriteResult<()>> {
        Maintenance::drop_segment(&*self.inner, segment, coverage)
    }
}

impl Clock for Hooked {
    fn witness<'a>(&'a self, scope: &'a Scope, nonce: [u8; 32]) -> BoxFuture<'a, ReadResult<Witnessed>> {
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Witness) { return Err(refusal) }
            Clock::witness(&*self.inner, scope, nonce).await
        })
    }

    fn bounded_time<'a>(&'a self, scope: &'a Scope) -> BoxFuture<'a, ReadResult<Witnessed>> {
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Witness) { return Err(refusal) }
            Clock::bounded_time(&*self.inner, scope).await
        })
    }
}

/// The fence certificate a `Cold` or `End` head's `Sealed` checkpoint carries, if any.
pub(crate) fn sealed_certificate(head: &mut Head) -> Option<&mut FenceCertificate> {
    let (Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Checkpoint(checkpoint), .. }) | Head::End { basis: RootBasis::Checkpoint(checkpoint), .. }) = head
    else { return None };
    match &mut checkpoint.evidence {
        CheckpointEvidence::Sealed { fence_certificate, .. } => Some(fence_certificate),
        CheckpointEvidence::Committed { .. } => None,
    }
}

/// A `Cold` or `End` whose basis certificate's first reply no longer verifies under its member's CA-bound identity.
pub(crate) fn forged_signature(mut head: Head) -> Head {
    if let Some(certificate) = sealed_certificate(&mut head) {
        certificate.replies[0].signature.signature[0] ^= 1;
    }
    head
}

/// A `Cold` or `End` whose basis certificate keeps one reply: a minority, which only a declared loss may record.
pub(crate) fn forged_minority(mut head: Head) -> Head {
    if let Some(certificate) = sealed_certificate(&mut head) {
        certificate.replies.truncate(1);
    }
    head
}

struct Pools {
    logs: HashMap<Pool, PoolLog>,
}

impl PoolLogs for Pools {
    fn of(&self, pool: &Pool) -> Result<PoolLog> {
        self.logs.get(pool).cloned().ok_or_else(|| Anomaly::incorrect("test", format!("no log for {pool}")))
    }
}

// -------------------------------------------------------------------------------------------------
// A cell

pub struct Node {
    pub lifecycle: Arc<CellLifecycle>,
    /// The node's log of its first pool.
    pub log: PoolLog,
    /// The node's bare handle of its first pool, for a test's own calls as this node.
    handle: Arc<MemoryLog>,
}

impl Node {
    /// `db`'s log in the node's first pool.
    pub fn db(&self, db: Db) -> DatabaseLog { self.log.database(db.0) }

    /// The capability to write `db`'s segment, as this node's key: what the node's writer appends through, for a
    /// test that appends as it.
    pub fn writer_of(&self, db: Db) -> Box<dyn LogWriter> {
        self.handle.writer_of(&self.log.database(db.0).db).expect("this node writes the head's segment")
    }
}

pub fn node(registers: &Registers, storage: &Arc<FakeStorage>, logs: Vec<(Pool, TestLog)>, name: &str, me: KeyDigest) -> Node {
    node_with_history_policy(registers, storage, logs, name, me, rtdb_cell::records::HistoryPolicy::default())
}

pub fn node_with_history_policy(
    registers: &Registers, storage: &Arc<FakeStorage>, logs: Vec<(Pool, TestLog)>, name: &str, me: KeyDigest,
    history_policy: rtdb_cell::records::HistoryPolicy,
) -> Node {
    let logs: Vec<(Pool, (PoolLog, Arc<MemoryLog>))> = logs.into_iter()
        .map(|(pool, log)| { let bound = log.bind(&pool, &storage.roots); (pool, bound) }).collect();
    let pool = logs[0].0.clone();
    let (log, handle) = logs[0].1.clone();
    storage.heads.lock().get_or_insert_with(|| log.clone());
    let options = Options {
        cell: Cell::new("c"), pool, node: NodeId::new(name), me, timing: Timing::default(), history_policy,
    };
    let pools = Pools { logs: logs.into_iter().map(|(pool, (log, _))| (pool, log)).collect() };
    let logs = LifecycleLogs { pools: Arc::new(pools), parent_roots: None };
    let lifecycle = CellLifecycle::new(registers.clone(), logs, storage.lifecycle_ports(), options, rtdb_effects::system::monotonic(), rtdb_effects::system::wall()).expect("lifecycle");
    Node { lifecycle, log, handle }
}

pub fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }

pub fn pool(name: &str) -> Pool { Pool::new(name) }

pub async fn head(log: &PoolLog, db: Db) -> Versioned<Head> { log.database(db.0).head().await.expect("head") }

pub(crate) async fn created(node: &Node, name: &str) -> Db {
    match node.lifecycle.create(name, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.expect("create") {
        Outcome::Created { db } => db,
        other => panic!("create answered {other:?}"),
    }
}

pub(crate) async fn advertise(registers: &Registers, pool: &Pool, name: &str, me: KeyDigest) {
    let node = NodeId::new(name);
    let record = MemberRecord {
        node: node.clone(),
        instance: Default::default(),
        zone: "a".into(),
        role: MemberRole::Node {
            writer_key: me,
            addr: format!("{name}:7000"),
            peer_cache: None,
            cache: None,
            schemas: Default::default(),
            draining: false,
            utilization: 0.0,
        },
        expires_at_millis: wall_millis() + 3_600_000,
    };
    let records = registers.control_records();
    let key = records.member_key(pool, &node).expect("key");
    records.members().create(&key, &record).await.expect("advertise");
}

pub(crate) async fn markers(registers: &Registers, pool: &Pool, db: Db, kind: DueKind) -> Vec<DueMarker> {
    registers.timers().markers_of(pool, &db.to_string()).await.expect("markers").into_iter().filter(|marker| marker.kind == kind).collect()
}

// -------------------------------------------------------------------------------------------------
// Timers and declared loss

/// Fires every due `dispose` marker of `db`, once each.
pub async fn fire_disposals(registers: &Registers, runner: &DueTimers, pool: &Pool, db: Db) {
    let now = wall_millis();
    for marker in markers(registers, pool, db, DueKind::Dispose).await {
        if marker.at <= now {
            runner.fire(&marker, now).await.expect("dispose");
        }
    }
}

pub fn evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2], terminated: vec!["i-0abc".into(), "i-0def".into()],
        statement: "both instances terminated in the console".into(), confirmed: true,
    }
}

/// `log`'s seal of `db` to `Hot` from `expected`: the installed head and the capability to write its segment.
pub async fn wake_as(log: &DatabaseLog, expected: HeadVersion) -> (Versioned<Head>, Box<dyn LogWriter>) {
    match log.heads.seal(&log.db, expected, Next::Hot { checkpoint: None }).await.unwrap() {
        Sealed::Hot { head, writer } => (head, writer),
        Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
    }
}

pub(crate) fn wall_millis() -> i64 {
    rtdb_effects::WallClock::now(&rtdb_effects::system::SystemEffects::new()).as_millis().max(0)
}
