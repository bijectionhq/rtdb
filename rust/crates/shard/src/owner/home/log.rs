//! Home's log in stage 1 (SHARD-v1 §0, §3 step 5): one Logkeeper log that home appends for every shard in arrival
//! order, each frame carrying its stream, its epochs and its version as a signed offset from its own log position
//! (§11 F2).

use rtdb_fold_persisted::row_deadlines::HandedReactionLanes;
use std::sync::{Arc, Mutex};

use logkeeper_contract::{Lsn, Refusal, WriteError};
use rtdb_fold_persisted::{
    row_deadlines::{RowDeadlineIndex, RowSelector, armed_timers, pending_timers},
};
use rtdb_unit_store::crypt::lineage::hold_fence::{GateCheck, HoldGate};
use rtdb_unit_store::{crypt::lineage, unit_store::UnitStore};
use rtdb_log::deadline::RowDeadlineHead;
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_history::frame_header::{FrameCoordinates, FrameStream, TenancyCommitment};
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{AppendFailure, Claim, Entry, Retained, SegmentLog, log_error, next, segment_log_error}};
use rtdb_tx::log_entry::RecordLog;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use crate::CommittedFrame;
use crate::multi::topology::handoff::{DeadlineSlots, HandedExpiries, MovedPlaces};
use crate::{StreamTail, stream_shard};
use rtdb_writer::writer::row_deadlines::{AutomaticExpiryEdits, ErasedReactions, GuardedElsewhere, DeadlineBatch, DeadlineEdits, DeadlineWriter, MemoryDeadlines, attempt_anomaly, settle as settle_deadlines};
use rtdb_fold_persisted::row_deadlines::ExpiryDeadline;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_log::append_capacity::AppendKind;
use rtdb_writer::due::RowDeadlineDue;
use rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment;
use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress};
use rtdb_keys::lineage::LineageKeys;
use rtdb_typed::submit::reaction::ReactionAddress;

/// Where a shard's database settles the row deadlines its frames edit (SHARD-v2 R12): the object store holding the
/// deadline index's pages, the memory its reads reserve, and the pool's timer sink. A log without one settles nothing,
/// as a database of one stream with no row-deadline store does not.
///
/// The pool knows a database of shards by home's id alone: a shard database's id carries no marker, so every deadline a
/// shard's frame arms or ends is reported under `home`, with the arming shard as a hint (SHARD-v2 R4, R12).
#[derive(Clone)]
pub struct DeadlineSink {
    objects: rtdb_store::register::RegisterStore,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    reporter: Option<Arc<dyn rtdb_writer::due::DueReporter>>,
    home: rtdb_store::register::Db,
    /// The database's lineage keys, which locate a changed row's placement coordinate when the owner's append projects its
    /// reactions (SHARD-v2 R73).
    keys: LineageKeys,
}

impl DeadlineSink {
    pub fn new(
        objects: rtdb_store::register::RegisterStore, memory: Arc<rtdb_budget::memory::MemoryBudget>,
        reporter: Option<Arc<dyn rtdb_writer::due::DueReporter>>, home: rtdb_store::register::Db, keys: LineageKeys,
    ) -> Self {
        Self { objects, memory, reporter, home, keys }
    }

    pub(crate) fn index<'a>(&'a self, pool: &'a rtdb_store::register::Pool, database: uuid::Uuid) -> RowDeadlineIndex<'a> {
        RowDeadlineIndex::new(&self.objects, &self.memory, pool, rtdb_store::register::Db(database))
    }

    async fn arm_restored_rows(&self, shard: ShardId, slots: &DeadlineSlots) -> Result<()> {
        if let Some(reporter) = &self.reporter {
            let target = rtdb_writer::due::DueTarget::Shard(shard);
            for timer in armed_timers(slots) {
                reporter.arm_row_deadline(self.home.0, &RowDeadlineDue { target, ..RowDeadlineDue::from(&timer) }).await?;
            }
        }
        Ok(())
    }
}

/// R87 X.37.5: what a frame's signed header says of its seat ([`HomeLog::frame_stamp`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameStamp {
    /// The seat epoch of the stream the frame was appended under; home's own stream carries none, and reads 0.
    pub epoch: u64,
    /// The committed system time the header was sealed at; `None` for an untimed frame.
    pub time: Option<Timestamp>,
}

impl FrameStamp {
    fn of(stream: FrameStream, time: Option<Timestamp>) -> Self {
        let epoch = match stream {
            FrameStream::Shard { epoch, .. } => epoch,
            FrameStream::Home | FrameStream::Control => 0,
        };
        Self { epoch, time }
    }
}

/// A frame as home appends it: its coordinates on the version line, its record, and any Pass B sections.
#[derive(Clone, Debug, PartialEq)]
pub struct LoggedFrame {
    pub coordinates: FrameCoordinates,
    pub record: Record,
    pub sections: rtdb_history::Entry,
    /// The post-effect edition for an unplaced Home frame, including an empty edition.
    pub(crate) tenancy: Option<TenancyCommitment>,
    /// The automatic-expiry delta its owner's staging derived (SHARD-v2 R69), staged under this frame's append: never encoded.
    pub expiries: AutomaticExpiryEdits,
    /// The cursor advances whose guard a held participant's custody slot judged (SHARD-v2 R73): never encoded.
    pub guarded: GuardedElsewhere,
    pub(crate) hold_mask: Option<rtdb_fold_core::erasure::LedgerMark>,
    /// R87 X.19, XT-TIME: the reserved slot's granted time of a Held or holder terminal, sealed in its header.
    pub(crate) time: Option<Timestamp>,
}

impl LoggedFrame {
    pub fn record(coordinates: FrameCoordinates, record: Record) -> Self {
        Self { coordinates, record, sections: rtdb_history::Entry::default(), tenancy: None, expiries: AutomaticExpiryEdits::default(), guarded: GuardedElsewhere::default(), hold_mask: None, time: None }
    }

    pub fn sections(coordinates: FrameCoordinates, sections: rtdb_history::Entry) -> Self {
        Self { coordinates, record: Record::Beacon, sections, tenancy: None, expiries: AutomaticExpiryEdits::default(), guarded: GuardedElsewhere::default(), hold_mask: None, time: None }
    }

    /// The version of the frame at `at`.
    pub fn version(&self, at: Lsn) -> Result<Version> { self.coordinates.version(at) }
}

/// What one append of home's log committed: home's committed seal for the group, and `upper`, the keepers' witness
/// `hi` at it, which bounds the instant the group was acknowledged (`Timestamp::MAX` where no keeper witnessed it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HomeAppended {
    pub seal: [u8; 32],
    pub upper: Timestamp,
}

/// The final recovered end of a seat that had an unknown append (Logkeeper API-v1 §5.3).
#[derive(Clone, Copy)]
pub struct RecoveredAppend {
    pub end: Lsn,
    pub appended: Option<HomeAppended>,
}

/// The append side of home's log: today's `Writer::append`, which only home holds.
#[async_trait::async_trait]
pub trait HomeLog: Send + Sync {
    /// The log position the next append starts at.
    fn next(&self) -> Lsn;

    /// The epoch of this particular installed Logkeeper seat.
    fn installed_epoch(&self) -> Option<WriterEpoch> { None }

    /// Confirms its installed writer through a fresh, unfenced round before serving a lease.
    async fn confirm_lease_epoch(&self) -> Result<WriterEpoch> {
        Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "This log cannot confirm an installed owner seat"))
    }

    /// Appends `frames` at consecutive log positions from [`Self::next`] as one group, and returns home's committed
    /// seal for it and the keepers' witness at it once the group is durable.
    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended>;

    /// On a descendant, keep independently accepted requests out of one hold-gated append.
    fn gates_family_holds(&self) -> bool { false }

    fn hold_gate(&self) -> Option<Arc<HoldGate>> { None }

    async fn publish_first_placement_mark(&self, _fold: &rtdb_history::mark_fold::MarkFold) -> Result<()> { Ok(()) }

    /// Recovers the exact end after an unknown append once the writer has been fenced.
    async fn recover_append(&self, _first: Lsn) -> Result<Option<RecoveredAppend>> { Ok(None) }

    /// Confirms this log's serving seat through the keeper's fresh read rule.
    async fn confirm_home_read(&self) -> Result<()> { self.settled_end().await.map(drop) }

    async fn settled_end(&self) -> Result<Lsn> { Ok(Lsn(self.next().0.saturating_sub(1))) }

    /// Reads a stream at a known physical end. The default implements the in-memory log's already-final end.
    async fn stream_end_at(&self, shard: ShardId, after: Version, end: Lsn) -> Result<Vec<CommittedFrame>> {
        Ok(self.stream_end(shard, after).await?.into_iter().filter(|frame| frame.lsn <= end).collect())
    }

    /// R79 §3.2 (S2, CR9): registers the segment this owner's log appends to with home through `registrar`, under `shard`'s
    /// epoch `epoch`, before the first append there: once per segment and epoch, and again by every roll in place. A log
    /// that is no owner's seat on a Logkeeper segment (home's, a memory log) registers nothing.
    async fn register_owner(&self, registrar: Arc<dyn rtdb_log::seat::SegmentRegistrar>, shard: ShardId, epoch: u64) -> Result<()> {
        let _ = (registrar, shard, epoch);
        Ok(())
    }

    /// The keepers' newest witnessed lower bound on now, as of the last append: a decision due before `T` is known late
    /// once it reaches `T` (SHARD-v1 §5, `admit_before`). `Timestamp::MIN` where nothing was witnessed, which finds
    /// nothing late.
    fn witnessed_lower(&self) -> Timestamp { Timestamp::MIN }

    /// Keeper-witnessed commit timestamp for batches granted by home.
    /// Logs without a keeper clock fall back to `fallback`.
    async fn commit_time(&self, fallback: Timestamp) -> Result<Timestamp> {
        Ok(fallback)
    }

    /// The newest keeper-witnessed lower bound any frame this log appended carries: what a replay of the log folds into
    /// its fold metadata so far. Keeper witnesses are physical facts about the log; home's writer folds every frame's,
    /// from every stream (SHARD-v1 §0, stage 1). `None` where no frame carried one.
    fn carried_witness(&self) -> Option<Timestamp> { None }

    /// The newest lower bound among the witnesses no frame carries yet, which the next frame appended carries.
    fn pending_witness(&self) -> Option<Timestamp> { None }

    /// The keepers' witness of one fresh round, `(lower, upper)`: the lower bound of the round and the commit timestamp
    /// [`Self::commit_time`] gives. A grant carries the lower bound to the shard writer, which judges a write's
    /// `not_before` on it (Pass E-window). A log without a keeper round gives its newest witnessed lower bound.
    async fn commit_window(&self, fallback: Timestamp) -> Result<(Timestamp, Timestamp)> {
        let upper = self.commit_time(fallback).await?;
        let lower = self.witnessed_lower();
        Ok((lower, upper.max(lower)))
    }

    /// Reads the database's durable census read fence, if configured.
    async fn census_fence(&self) -> Result<Option<Timestamp>> {
        Ok(None)
    }

    /// `shard`'s frames above `after` that the log holds, read where they lie, in version order: what home reads when a
    /// writer reopens its stream after a submission whose outcome is unknown ([`crate::OwnerPort::reopen`]). A log that
    /// reads no frame back refuses.
    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        let _ = (shard, after);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home log reads no stream back"))
    }

    /// R87 X.37.5: what the signed header of `shard`'s frame at `version` carries of its seat, `None` where the log holds no such
    /// frame: the seat epoch it was appended under and the committed time it was sealed at. A resumed home relearns a durable
    /// `Held`'s epoch and hold time from them (X.37.2); nothing else stores either. A log that reads no frame back refuses.
    async fn frame_stamp(&self, shard: ShardId, version: Version) -> Result<Option<FrameStamp>> {
        let _ = (shard, version);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home log reads no frame header back"))
    }

    /// Reads the retained Home records that reconstruct an open owner-loss roster.
    async fn loss_roster_records(&self) -> Result<Vec<ShardRecord>> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This Home log cannot read loss roster records"))
    }

    /// The restorable version in force on Home's log, which a root published now records as its
    /// `writer_history_floor` (as `flush::history_floor_in_force` reads it for a database of one shard). A log with no
    /// head annex to read it from is one no restore can reinstate a cut of, so none is in force: the floor is its first
    /// position.
    async fn restorable_version(&self) -> Result<Version> { Ok(Version(0)) }

    /// Raises the restorable floor to the signed `version` of the first frame the owner keeps, at `at` in its own log (SHARD-v2 R1).
    /// The annex records the version, and the keeper judges the physical boundary.
    /// Returns whether the version rose.
    /// A log with no head annex has no floor to raise.
    async fn raise_restorable_floor(&self, version: Version, at: Lsn) -> Result<bool> {
        let _ = (version, at);
        Ok(false)
    }

    /// The version ceiling on this log's database head (R60 RV2, RV3): no version of the line above it was ever granted.
    /// `None` where none is recorded. A log with no head annex records none.
    async fn version_ceiling(&self) -> Result<Option<Version>> { Ok(None) }

    /// Raises the version ceiling on this log's database head to `ceiling` by compare-and-set (R60 RV2), and returns the
    /// ceiling in force after it, at least `ceiling`: home calls it before a version lease above the ceiling is durable.
    /// Monotone: a ceiling at or below the one in force changes nothing. A log with no head annex has no head for a
    /// successor to read a ceiling from, so it bounds nothing and answers `ceiling`.
    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { Ok(ceiling) }

    /// The row-deadline slots of the rows `moved` holds, as this log's database holds them now (SHARD-v2 R12, SHARD-v1
    /// V8): what a handoff of those places carries to the receiver's database. A log that settles no deadlines holds none.
    async fn moved_slots(&self, moved: &MovedPlaces) -> Result<DeadlineSlots> {
        let _ = moved;
        Ok(DeadlineSlots::new())
    }

    /// Captures the giver's keyed partitions for members that have cells in the moved ranges.
    async fn moved_reaction_lanes(
        &self, _touches: &(dyn for<'address> Fn(&'address ReactionAddress) -> bool + Sync),
    ) -> Result<HandedReactionLanes> {
        Ok(HandedReactionLanes::default())
    }

    /// Makes the moved rows' slots the giver's and carries the logical keyed lane partitions.
    /// Idempotent. A log that settles no deadlines refuses custody it cannot hold.
    async fn adopt_slots(&self, moved: &MovedPlaces, slots: DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> {
        let _ = moved;
        if slots.is_empty() && lanes.is_empty() {
            return Ok(());
        }
        Err(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "This log's database settles no row deadlines, so it cannot hold the slots a handoff moves to it"))
    }

    /// The automatic expiries of the rows `moved` holds in this log's database's index now (SHARD-v2 R69): what a handoff of
    /// their cells carries to the receiver beside their slots. A log that settles no deadlines holds none.
    async fn moved_expiries(&self, moved: &MovedPlaces) -> Result<HandedExpiries> {
        let _ = moved;
        Ok(HandedExpiries::new())
    }

    /// Adds `expiries`, the giver's automatic expiries of the rows `moved` holds, to this log's database's index (SHARD-v2
    /// R69): idempotent and additive.
    async fn adopt_expiries(&self, moved: &MovedPlaces, expiries: HandedExpiries) -> Result<()> {
        let _ = moved;
        self.stage_automatic_expiries(vec![AutomaticExpiryEdits::adopting(expiries)]).await
    }

    /// Publishes `erased`, in order, to this log's database's reaction custody by one head CAS over the roots its appends
    /// settled (SHARD-v2 R73), the wakes it arms naming `shard`. A log that settles no deadlines holds no custody, and takes
    /// none.
    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<ErasedReactions>) -> Result<()> {
        let _ = (shard, erased);
        Ok(())
    }

    /// Publishes `edits`, in order, to this log's database's automatic-expiry index by one head CAS over the roots its
    /// appends settled (SHARD-v2 R69). A log that settles no deadlines holds no index, as its appends settle none of their
    /// frames' edits, and takes none.
    async fn stage_automatic_expiries(&self, edits: Vec<AutomaticExpiryEdits>) -> Result<()> {
        let _ = edits;
        Ok(())
    }

    /// The first `limit` automatic expiries due at or before `through`, in time order (SHARD-v2 R69, R48). None from a log
    /// that settles no deadlines.
    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&ExpiryDeadline>) -> Result<Vec<ExpiryDeadline>> {
        let _ = (through, limit, after);
        Ok(Vec::new())
    }

    /// The earliest automatic expiry this log's database's index holds, due or not (SHARD-v2 R69).
    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { Ok(None) }

    /// The reaction enrollments this log's database holds in its custody root (SHARD-v2 R73): what a handoff carries to the
    /// receiver, every custody owner holding them with their stock. A log that settles no deadlines holds none.
    async fn reaction_enrollments(&self) -> Result<Vec<ReactionEnrollment>> { Ok(Vec::new()) }

    /// Joins a giver's reaction enrollments into this log's custody root, each with its principal, selection, enrollment
    /// version and stock (SHARD-v2 R73). Idempotent: an identical enrollment is kept as it stands. A log that settles no
    /// deadlines refuses enrollments it cannot hold, and takes none quietly.
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<ReactionEnrollment>) -> Result<()> {
        if enrollments.is_empty() {
            return Ok(());
        }
        Err(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "This log's database settles no row deadlines, so it cannot hold reaction enrollments"))
    }

    /// The event of the pending firing the custody slot of the cursor of `interest` at the member place `place` holds in
    /// `custodian`, a database of this log's pool (`None`: home's, the database of shards), at its head now (SHARD-v2 R73): how a coordinator of a reaction `Xact`
    /// learns, with every participant held, which custody owner holds the firing its cursor advance consumes. `None` where
    /// the slot is armed or absent, or the custody root holds no enrollment of the interest. A log that reads no other
    /// database refuses, and the coordinator keeps the guard at its own slot (fails closed).
    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        let _ = (custodian, interest, place);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This log reads no other database's reaction custody"))
    }

    /// What an exact restore of this log's database's reaction custody to `cut` adopts (SHARD-v2 R73 at N > 1, R60 §4): the
    /// custody root's checkpoint at or below the cut ([`rtdb_fold_persisted::row_deadlines::ReactionBasis`]), `None` where it
    /// holds no reaction custody. A log that settles no deadlines holds none.
    async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        let _ = cut;
        Ok(None)
    }

    /// Reconciles ordinary ROW deadlines before this owner applies a sharded restore.
    async fn restore_row_deadlines(&self, _restore: &crate::RowRestore<'_>) -> Result<()> { Ok(()) }

    /// Rewinds this log's database's reaction custody to its exact checkpoint at `cut`, under the restore whose `Restored` frame
    /// lies at `marker` and caps time at `cap` (SHARD-v2 R73 at N > 1, R60 §4, R63): the same transition the single owner's
    /// restore stages (`RowDeadlineIndex::stage_reaction_rewind`), published in one head CAS, and each wake it arms anew armed
    /// at the pool under `shard`. Once per marker: repeated, it changes nothing. A log that settles no deadlines holds none.
    async fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, shard: ShardId) -> Result<()> {
        let _ = (cut, cap, marker, shard);
        Ok(())
    }

    /// `chain` linked over the evidence of every frame at `from..=through`, in log order: the chain a `RootPublish`
    /// covering `through` carries, as today's flush links it (`chain_link` over each frame's evidence). A log that
    /// reads no frame evidence back refuses.
    async fn chain(&self, chain: [u8; 32], from: Lsn, through: Lsn) -> Result<[u8; 32]> {
        let _ = (chain, from, through);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home log reads no frame evidence back"))
    }
}

/// Home's log over its seated Logkeeper log: today's one append path (`SegmentLog::append`), which only home's writer
/// holds. Each frame is sealed under home's writer epoch at the coordinates home placed it at, so its header names its
/// stream, its epochs and its signed offset, and the group's seal is the keepers' committed seal over its last frame.
pub struct SegmentHomeLog {
    db_log: SegmentLog,
    units: Arc<UnitStore>,
    epoch: WriterEpoch,
    census_fence: Option<CensusFence>,
    hold_gate: Option<Arc<HoldGate>>,
    /// Where the row deadlines the frames edit settle (R12); `None` settles none.
    deadlines: Option<DeadlineSink>,
    /// Whether this database's custody root holds a reaction enrollment (SHARD-v2 R73), as last read: `None` until read,
    /// and again after an append or a handoff that edits the enrollments.
    enrolled: Mutex<Option<bool>>,
    /// The log position the next append starts at: one past the acknowledged head.
    next: Mutex<Lsn>,
    /// The newest keeper-witnessed lower bound a frame appended through this log carries.
    carried: Mutex<Option<Timestamp>>,
    /// R79 §3.2: the seal archive of the owner database this log appends to, which every acknowledged append feeds before it
    /// answers, as home's writer feeds its own. `None` for home's log, whose writer feeds home's archive, and for a reader.
    archive: Option<rtdb_writer::cut_evidence::ArchiveFeed>,
    placement_mark_published: std::sync::atomic::AtomicBool,
}

struct CensusFence {
    reader: Arc<dyn rtdb_writer::CensusFenceReader>,
    cell: rtdb_store::register::Cell,
    database: rtdb_store::register::Db,
}

impl SegmentHomeLog {
    /// Home's log over `db_log`, seated under the writer epoch `epoch`, whose acknowledged head is `head`.
    pub fn new(db_log: SegmentLog, units: Arc<UnitStore>, epoch: WriterEpoch, head: Lsn) -> Result<Self> {
        Ok(Self {
            db_log, units, epoch, census_fence: None, hold_gate: None, deadlines: None, enrolled: Mutex::new(None), next: Mutex::new(next(head)?),
            carried: Mutex::new(None), archive: None, placement_mark_published: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// This log, an owner writer's, feeding `archive`, its own database's seal archive, after every acknowledged append and
    /// before the append answers (R79 §3.2 "Sources of seals" 4).
    pub fn with_archive(self, archive: rtdb_writer::cut_evidence::ArchiveFeed) -> Self {
        Self { archive: Some(archive), ..self }
    }

    pub(crate) fn with_hold_gate(self, hold_gate: Option<Arc<HoldGate>>) -> Self {
        Self { hold_gate, ..self }
    }

    /// Attaches the logical database's durable census read fence to this log.
    pub fn with_census_fence_reader(
        self, logical: &rtdb_log::DatabaseLog, reader: Option<Arc<dyn rtdb_writer::CensusFenceReader>>,
    ) -> Self {
        let census_fence = reader.map(|reader| CensusFence {
            reader,
            cell: rtdb_store::register::Cell::new(logical.db.cell.as_str()),
            database: rtdb_store::register::Db(logical.database()),
        });
        Self { census_fence, ..self }
    }

    /// This log, settling the row deadlines its frames edit into `deadlines` in the append that holds them (R12).
    pub fn with_deadlines(self, deadlines: DeadlineSink) -> Self {
        Self { deadlines: Some(deadlines), ..self }
    }

    fn set_next(&self, at: Lsn) {
        *self.next.lock().unwrap_or_else(|error| error.into_inner()) = at;
    }

    /// The deadline index of this log's database and the roots its head holds now, or `None` where the log settles no
    /// deadlines (SHARD-v2 R12, R69).
    async fn open_index(&self) -> Result<Option<(RowDeadlineIndex<'_>, RowDeadlineRoots)>> {
        let Some(sink) = &self.deadlines else { return Ok(None) };
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
        let roots = match seat.log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)? {
            RowDeadlineHead::Open(roots) => roots,
            RowDeadlineHead::Moving(_) | RowDeadlineHead::Frozen { .. } | RowDeadlineHead::Gone => return Err(rtdb_log::no_writer()),
        };
        let pool = rtdb_store::register::Pool::new(seat.log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(self.db_log.database));
        Ok(Some((index, roots)))
    }

    /// Whether this database's custody root holds a reaction enrollment (SHARD-v2 R73), read once and kept until an edit of them.
    async fn holds_enrollments(&self) -> Result<bool> {
        if let Some(enrolled) = *self.enrolled.lock().unwrap_or_else(|error| error.into_inner()) {
            return Ok(enrolled);
        }
        let enrolled = match self.open_index().await? {
            Some((index, roots)) => !index.reaction_enrollments(roots).await?.is_empty(),
            None => false,
        };
        *self.enrolled.lock().unwrap_or_else(|error| error.into_inner()) = Some(enrolled);
        Ok(enrolled)
    }

    fn forget_enrollments(&self) { *self.enrolled.lock().unwrap_or_else(|error| error.into_inner()) = None; }
}

#[async_trait::async_trait]
impl HomeLog for SegmentHomeLog {
    fn installed_epoch(&self) -> Option<WriterEpoch> { self.db_log.seat().map(|seat| seat.epoch) }

    async fn confirm_lease_epoch(&self) -> Result<WriterEpoch> {
        self.db_log.head().await.map_err(segment_log_error)?;
        self.installed_epoch().ok_or_else(rtdb_log::no_writer)
    }

    fn gates_family_holds(&self) -> bool { self.hold_gate.is_some() }

    fn hold_gate(&self) -> Option<Arc<HoldGate>> { self.hold_gate.clone() }

    async fn confirm_home_read(&self) -> Result<()> {
        self.db_log.head().await.map(drop).map_err(segment_log_error)
    }

    async fn publish_first_placement_mark(&self, fold: &rtdb_history::mark_fold::MarkFold) -> Result<()> {
        use std::sync::atomic::Ordering::{Acquire, Release};
        use rtdb_history::{certificate::{HomeProof, SealedFrame}, frame_header::FrameStream};

        if self.placement_mark_published.load(Acquire) { return Ok(()); }
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let Some(registers) = &seat.log.scoped_heads else { return Ok(()) };
        let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
        if let Some(proof) = observed.placement_mark(&seat.log.db).map_err(rtdb_log::log_error)? {
            if &proof.fold != fold { return Err(Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
                "The installed placement Mark differs from the first Mark in the folded prefix")); }
            self.placement_mark_published.store(true, Release);
            return Ok(());
        }
        let required = || Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
            "The original seal of the first placement Mark is unavailable").with_context("cut", fold.w.into());
        let archive = self.archive.as_ref().ok_or_else(required)?;
        let end = self.db_log.head().await.map_err(segment_log_error)?;
        // R87 X.36.1: a Mark frame sits at or above the cut its fold certifies; the digest names it.
        let at = Version(fold.w);
        let frame = certificate_in_stream(
            Lsn(1), end, at, Version(u64::MAX), |stream| stream == FrameStream::Home, Some(fold.digest()),
            |lsn| archive.original_frame(&seat.log, lsn),
        ).await?;
        let frame = match frame {
            Some(frame) => frame,
            None => certificate_in_stream(
                Lsn(1), end, at, Version(u64::MAX), |stream| stream == FrameStream::Control, Some(fold.digest()),
                |lsn| archive.original_frame(&seat.log, lsn),
            ).await?.ok_or_else(required)?,
        };
        let seal = frame.witness.seal.ok_or_else(required)?;
        let proof = HomeProof {
            frame: SealedFrame { genesis: frame.witness.genesis, seal, opening: frame.frame.opening, path: frame.frame.path },
            fold: fold.clone(),
        };
        registers.publish_placement_mark(&seat.log.db, self.epoch.0, &proof).await.map_err(rtdb_log::log_error)?;
        self.placement_mark_published.store(true, Release);
        Ok(())
    }

    fn next(&self) -> Lsn { *self.next.lock().unwrap_or_else(|error| error.into_inner()) }

    async fn register_owner(&self, registrar: Arc<dyn rtdb_log::seat::SegmentRegistrar>, shard: ShardId, epoch: u64) -> Result<()> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        seat.writer.register_owner(registrar, shard.0, epoch).await
    }

    async fn restorable_version(&self) -> Result<Version> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        rtdb_writer::flush::history_floor_in_force(&seat.log).await.map(Version)
    }

    async fn raise_restorable_floor(&self, version: Version, at: Lsn) -> Result<bool> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let floor = rtdb_log::restorable_floor::RestorableFloor { position: version.0, time_micros: None };
        rtdb_writer::flush::raise_log_floor(&seat.log, floor, at).await
    }

    async fn version_ceiling(&self) -> Result<Option<Version>> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        seat.log.version_ceiling().await.map_err(rtdb_log::write_error)
    }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        seat.log.raise_version_ceiling(ceiling).await.map_err(rtdb_log::write_error)
    }

    async fn moved_slots(&self, moved: &MovedPlaces) -> Result<DeadlineSlots> {
        let Some((index, roots)) = self.open_index().await? else { return Ok(DeadlineSlots::new()) };
        index.moved_slots(roots, &|row| moved.holds(row)).await
    }

    async fn moved_expiries(&self, moved: &MovedPlaces) -> Result<HandedExpiries> {
        let Some((index, roots)) = self.open_index().await? else { return Ok(HandedExpiries::new()) };
        index.moved_automatic_expiries(roots, &|expiry| moved.holds_expiry(expiry)).await
    }

    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&ExpiryDeadline>) -> Result<Vec<ExpiryDeadline>> {
        let Some((index, roots)) = self.open_index().await? else { return Ok(Vec::new()) };
        index.automatic_expiry_page(roots, through.0, limit, after).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> {
        let Some((index, roots)) = self.open_index().await? else { return Ok(None) };
        Ok(index.next_automatic_expiry(roots).await?.map(Timestamp))
    }

    /// Stages `erased` over the custody root the head holds and publishes it in one head CAS, after any reservation an earlier
    /// append left is decided, then tells the pool of the wakes it armed (SHARD-v2 R73). Published again it observes again,
    /// which arms no second wake.
    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<ErasedReactions>) -> Result<()> {
        if erased.iter().all(ErasedReactions::is_empty) {
            return Ok(());
        }
        let Some(sink) = &self.deadlines else { return Ok(()) };
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let pool = rtdb_store::register::Pool::new(seat.log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(self.db_log.database));
        let target = rtdb_writer::due::DueTarget::Shard(shard);
        rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
        for _ in 0..8 {
            let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
            let roots = match RowDeadlineHead::from_head(&observed) {
                Ok(RowDeadlineHead::Open(roots)) => roots,
                Ok(_) => return Err(rtdb_log::no_writer()),
                Err(Refusal::Busy) => {
                    rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
                    continue;
                }
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            let mut staged = roots;
            let mut armed = Vec::new();
            for erase in &erased {
                let (next, woken) = erase.stage(&index, staged, &sink.keys, target).await?;
                staged = next;
                armed.extend(woken);
            }
            if staged == roots {
                return Ok(());
            }
            // The pool learns of each wake before the root holding it is published, as an append's reservation arms its
            // timers first: a CAS that then loses arms a due whose slot never holds it, which fires a quiet end.
            if let Some(reporter) = &sink.reporter {
                for due in &armed {
                    reporter.arm_row_deadline(sink.home.0, due).await?;
                }
            }
            match seat.log.compare_row_deadline_roots(observed, staged).await {
                Ok(_) => return Ok(()),
                Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Busy)) => {}
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    /// Stages `edits` over the roots the head holds and publishes them in one head CAS, after any reservation an earlier
    /// append left is decided, as the single owner retires a validated page (SHARD-v2 R69): published again unchanged, they
    /// change nothing.
    async fn stage_automatic_expiries(&self, edits: Vec<AutomaticExpiryEdits>) -> Result<()> {
        if edits.iter().all(AutomaticExpiryEdits::is_empty) {
            return Ok(());
        }
        // Its appends settle none of their frames' edits either.
        let Some(sink) = &self.deadlines else { return Ok(()) };
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let pool = rtdb_store::register::Pool::new(seat.log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(self.db_log.database));
        rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
        for _ in 0..8 {
            let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
            let roots = match RowDeadlineHead::from_head(&observed) {
                Ok(RowDeadlineHead::Open(roots)) => roots,
                Ok(_) => return Err(rtdb_log::no_writer()),
                Err(Refusal::Busy) => {
                    rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
                    continue;
                }
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            let mut staged = roots;
            for edit in &edits {
                staged = edit.stage(&index, staged).await?;
            }
            if staged == roots {
                return Ok(());
            }
            match seat.log.compare_row_deadline_roots(observed, staged).await {
                Ok(_) => return Ok(()),
                Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Busy)) => {}
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    async fn moved_reaction_lanes(
        &self, touches: &(dyn for<'address> Fn(&'address ReactionAddress) -> bool + Sync),
    ) -> Result<HandedReactionLanes> {
        let Some((index, roots)) = self.open_index().await? else { return Ok(HandedReactionLanes::default()) };
        index.handed_reaction_lanes(roots, touches).await
    }

    /// Publishes the receiver's roots with the moved places' slots made `slots`, in one head CAS over the roots its
    /// frames settled: a handoff the receiver's `Adopted` follows, repeated with the same slots, changes nothing.
    async fn adopt_slots(&self, moved: &MovedPlaces, slots: DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> {
        let Some(sink) = &self.deadlines else {
            return if slots.is_empty() && lanes.is_empty() { Ok(()) } else {
                Err(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "This log's database settles no row deadlines, so it cannot hold the slots a handoff moves to it"))
            };
        };
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let pool = rtdb_store::register::Pool::new(seat.log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(self.db_log.database));
        // A reservation an earlier append left on the head is decided first.
        rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
        // A reaction custody slot is reconciled with the receiver's own slot of the same cursor, never made the giver's
        // alone: the receiver may observe the cells it already owned (SHARD-v2 R73). Its own slots of cursors the giver
        // hands no slot of stay as they are.
        let (ordinary, handed): (DeadlineSlots, DeadlineSlots) = slots.into_iter()
            .partition(|(row, _)| ReactionAddress::parts(&row.row_key).is_none());
        let ordinary_rows = |row: &RowAddress| ReactionAddress::parts(&row.row_key).is_none() && moved.holds(row);
        for _ in 0..8 {
            let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
            let roots = match RowDeadlineHead::from_head(&observed) {
                Ok(RowDeadlineHead::Open(roots)) => roots,
                Ok(_) => return Err(rtdb_log::no_writer()),
                Err(Refusal::Busy) => {
                    rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
                    continue;
                }
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            let mut incoming = ordinary.clone();
            let mut dropped = Vec::new();
            for (row, given) in &handed {
                let (merged, ended) = given.reconcile_reaction(&index.slots(roots, row).await?);
                if let Some(ended) = ended { dropped.push(reaction_due(row, ended.schedule())); }
                incoming.insert(row.clone(), merged);
            }
            let lane_at = if lanes.is_empty() {
                None
            } else {
                Some(moved.lane_checkpoint().ok_or_else(|| Anomaly::from_code(crate::CERTIFICATE_REQUIRED,
                    "Carried keyed lanes require a handoff or restore version"))?)
            };
            let lanes_root = match lane_at {
                Some(at) => index.adopt_reaction_lanes(roots, &lanes, at).await?,
                None => roots,
            };
            let mut next = index.stage_handed(lanes_root, incoming, &ordinary_rows).await?;
            if let Some(at) = lane_at
                && (next != roots || index.reaction_cut(roots, at).await?.is_none_or(|(checkpoint, _)| checkpoint < at))
            {
                next = index.record_reaction_cut(next, at).await?;
            }
            if next == roots {
                return Ok(());
            }
            match seat.log.compare_row_deadline_roots(observed, next).await {
                Ok(_) => {
                    // The generation a reconciliation dropped ends at the pool: the kept one owns the cursor's wake.
                    if let Some(reporter) = sink.reporter.as_ref().filter(|_| !dropped.is_empty())
                        && let Err(error) = reporter.row_deadlines_ended(sink.home.0, &dropped).await
                    {
                        tracing::warn!(code = %error.code, database = %sink.home.0,
                            "The pool did not forget the reaction wake a custody handoff dropped; its readers forget it");
                    }
                    return Ok(());
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Busy)) => {}
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    async fn reaction_enrollments(&self) -> Result<Vec<ReactionEnrollment>> {
        let Some((index, roots)) = self.open_index().await? else { return Ok(Vec::new()) };
        index.reaction_enrollments(roots).await
    }

    /// Reads the custodian's deadline index at its head through this seat's pool (the index is pool storage, readable by any
    /// seat of the pool, as the pool's fired-index check reads it): its custody root's enrollment of the interest locates the
    /// cursor's custody address, and its slot there answers the pending firing.
    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        let Some(sink) = &self.deadlines else { return Ok(None) };
        let database = custodian.unwrap_or(sink.home.0);
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let log = seat.log.sibling(database);
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let roots = match log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)? {
            RowDeadlineHead::Open(roots) => roots,
            RowDeadlineHead::Moving(_) | RowDeadlineHead::Frozen { .. } | RowDeadlineHead::Gone => return Err(rtdb_log::log_error(Refusal::Busy)),
        };
        let pool = rtdb_store::register::Pool::new(log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(database));
        let enrollments = index.reaction_enrollments(roots).await?;
        let Some(address) = rtdb_writer::writer::row_deadlines::cursor_address(&enrollments, interest, place) else { return Ok(None) };
        Ok(rtdb_writer::writer::row_deadlines::pending_firing(&index.slots(roots, address.row()).await?))
    }

    async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        let Some((index, roots)) = self.open_index().await? else { return Ok(None) };
        index.reaction_restore_basis(roots, cut).await
    }

    /// Publishes an owner's ordinary slots, fired order and restore marker in one fenced head CAS.
    async fn restore_row_deadlines(&self, restore: &crate::RowRestore<'_>) -> Result<()> {
        let Some(sink) = &self.deadlines else { return Ok(()) };
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let segment = seat.segment().id;
        let pool = rtdb_store::register::Pool::new(seat.log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(self.db_log.database));
        let marker = restore.marker.0;
        let cut = restore.cut();
        let mut folded = None;
        let mut witnessed_upper = None;
        for _ in 0..8 {
            rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
            let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
            if observed.value.segment().is_none_or(|current| current.id != segment) {
                return Err(rtdb_log::no_writer());
            }
            let roots = match RowDeadlineHead::from_head(&observed) {
                Ok(RowDeadlineHead::Open(roots)) => roots,
                Ok(_) => return Err(rtdb_log::no_writer()),
                Err(Refusal::Busy) => continue,
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            let applied = index.row_restore_marker(roots).await?;
            if applied.is_some_and(|applied| applied > marker) { return Ok(()); }
            let own = restore.share()?;
            let cell_of = restore.cell_of();
            let selector = RowSelector::Cells { ranges: &own, home: restore.shard == ShardId::HOME, cell_of: &*cell_of };
            let ordinary = |row: &RowAddress| ReactionAddress::parts(&row.row_key).is_none() && selector.selects(row);
            let before = index.moved_slots(roots, &ordinary).await?;
            if applied == Some(marker) {
                // A previous attempt can publish the slots before it reports their new invitations.
                return sink.arm_restored_rows(restore.shard, &before).await;
            }
            if folded.is_none() {
                let rows = rtdb_fold_persisted::persisted::folded_row_deadlines(restore.head, restore.buffers, &sink.memory, cut).await?;
                restore.check_custody(sink.home.0, rows.keys(), &cell_of, selector)?;
                folded = Some(rows);
            }
            let folded = folded.as_ref().expect("the owner folded its ROW deadlines at the cut");
            let upper = match witnessed_upper {
                None if folded.is_empty() => Timestamp::MIN,
                Some(upper) => upper,
                None => {
                    let upper = rtdb_log::KeeperTime::new(&seat.log).witness(rtdb_log::time::fresh_nonce()).await?.upper();
                    witnessed_upper = Some(upper);
                    upper
                }
            };
            let restored = index.restored_row_slots(roots, folded.clone(), &before, cut, marker, upper, &selector).await?;
            let mut changes: DeadlineSlots = before.keys().map(|row| (row.clone(), Default::default())).collect();
            changes.extend(restored.clone());
            let next = index.stage_rows(roots, changes).await?;
            let marked = index.record_row_restore(next, marker).await?;

            let target = rtdb_writer::due::DueTarget::Shard(restore.shard);
            match seat.log.compare_row_deadline_roots(observed, marked).await {
                Ok(_) => {
                    sink.arm_restored_rows(restore.shard, &restored).await?;
                    if let Some(reporter) = &sink.reporter {
                        let kept: std::collections::BTreeSet<_> = armed_timers(&restored).into_iter().chain(pending_timers(&restored))
                            .map(|timer| timer.event_id).collect();
                        let ended: Vec<_> = armed_timers(&before).into_iter().chain(pending_timers(&before))
                            .filter(|timer| !kept.contains(&timer.event_id)).map(|timer| RowDeadlineDue { target, ..RowDeadlineDue::from(&timer) }).collect();
                        if let Err(error) = reporter.row_deadlines_ended(sink.home.0, &ended).await {
                            tracing::warn!(code = %error.code, "The pool did not forget stale ROW deadlines; their slots no longer validate them");
                        }
                    }
                    return Ok(());
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Busy)) => {}
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    /// Stages the rewind over the roots this database's frames settled, after any reservation an earlier append left is decided,
    /// and publishes it in one head CAS; then arms each wake it re-armed under the pool's id of the database, `shard` its hint.
    async fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, shard: ShardId) -> Result<()> {
        let Some(sink) = &self.deadlines else { return Ok(()) };
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let pool = rtdb_store::register::Pool::new(seat.log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(self.db_log.database));
        rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
        self.forget_enrollments();
        for _ in 0..8 {
            let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
            let roots = match RowDeadlineHead::from_head(&observed) {
                Ok(RowDeadlineHead::Open(roots)) => roots,
                Ok(_) => return Err(rtdb_log::no_writer()),
                Err(Refusal::Busy) => {
                    rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
                    continue;
                }
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            let (restored, rearmed) = index.stage_reaction_rewind(roots, cut, cap, marker).await?;
            if restored == roots {
                return Ok(());
            }
            let published = seat.log.compare_row_deadline_roots(observed, restored).await;
            match published {
                Ok(_) => {
                    if let Some(reporter) = &sink.reporter {
                        for timer in rtdb_fold_persisted::row_deadlines::armed_timers(&rearmed) {
                            let due = RowDeadlineDue { target: rtdb_writer::due::DueTarget::Shard(shard), ..RowDeadlineDue::from(&timer) };
                            reporter.arm_row_deadline(sink.home.0, &due).await?;
                        }
                    }
                    return Ok(());
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Busy)) => {}
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    /// Joins the giver's enrollments in one head CAS over the roots this database's frames settled: repeated with the same
    /// enrollments it changes nothing, an identical enrollment staged again keeping its version and stock.
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<ReactionEnrollment>) -> Result<()> {
        if enrollments.is_empty() { return Ok(()); }
        let Some(sink) = &self.deadlines else {
            return Err(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "This log's database settles no row deadlines, so it cannot hold reaction enrollments"));
        };
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let pool = rtdb_store::register::Pool::new(seat.log.db.pool.as_str());
        let index = RowDeadlineIndex::new(&sink.objects, &sink.memory, &pool, rtdb_store::register::Db(self.db_log.database));
        rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
        self.forget_enrollments();
        for _ in 0..8 {
            let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
            let roots = match RowDeadlineHead::from_head(&observed) {
                Ok(RowDeadlineHead::Open(roots)) => roots,
                Ok(_) => return Err(rtdb_log::no_writer()),
                Err(Refusal::Busy) => {
                    rtdb_writer::writer::row_deadlines::settle(&seat.log).await?;
                    continue;
                }
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            let mut joined = roots;
            for entry in &enrollments {
                joined = index.stage_reaction_enroll(joined, entry.principal, entry.interest.clone(), entry.enrolled_at).await?;
            }
            if joined == roots {
                return Ok(());
            }
            match seat.log.compare_row_deadline_roots(observed, joined).await {
                Ok(_) => return Ok(()),
                Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Busy)) => {}
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    /// The seat's newest witness, as today's writer reads it at its own append (`Authority::witnessed_lower`).
    fn witnessed_lower(&self) -> Timestamp {
        self.db_log.seat().and_then(|seat| seat.witnessed.latest()).map_or(Timestamp::MIN, |witness| Timestamp(witness.lo))
    }

    async fn commit_time(&self, fallback: Timestamp) -> Result<Timestamp> {
        Ok(self.commit_window(fallback).await?.1)
    }

    async fn commit_window(&self, _fallback: Timestamp) -> Result<(Timestamp, Timestamp)> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let fresh = rtdb_log::KeeperTime::new(&seat.log).bounded().await?;
        let fence = self.census_fence().await?.unwrap_or(Timestamp::MIN);
        // The lower bound only rises: never below what an earlier append witnessed.
        let lower = fresh.lower().max(self.witnessed_lower());
        Ok((lower, fresh.upper().max(fence).max(lower)))
    }

    fn carried_witness(&self) -> Option<Timestamp> { *self.carried.lock().unwrap_or_else(|error| error.into_inner()) }

    fn pending_witness(&self) -> Option<Timestamp> {
        self.db_log.seat().and_then(|seat| seat.witnessed.pending_lower()).map(Timestamp)
    }

    async fn census_fence(&self) -> Result<Option<Timestamp>> {
        let Some(fence) = &self.census_fence else { return Ok(None); };
        Ok(fence.reader.read(&fence.cell, fence.database).await?.map(Timestamp))
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        StreamTail::tail(self, shard, after, Version(u64::MAX)).await
    }

    async fn frame_stamp(&self, shard: ShardId, version: Version) -> Result<Option<FrameStamp>> {
        let end = self.db_log.head().await.map_err(segment_log_error)?;
        let (_, retained) = self.db_log.read_retained(end, |at, bytes| {
            let entry = self.db_log.decode(at, bytes)?;
            let time = rtdb_log::segment_log::commitment::StoredFrame::opening(bytes)?.header.system_time();
            Ok((entry.coordinates, time))
        }).await?;
        for Retained { at, entry: (coordinates, time), .. } in retained {
            if stream_shard(coordinates.stream) == Some(shard) && coordinates.version(at)? == version {
                return Ok(Some(FrameStamp::of(coordinates.stream, time)));
            }
        }
        Ok(None)
    }

    async fn loss_roster_records(&self) -> Result<Vec<ShardRecord>> {
        let end = self.db_log.head().await.map_err(segment_log_error)?;
        let (_, retained) = self.db_log.read_retained(end, |at, bytes| self.db_log.decode(at, bytes)).await?;
        Ok(retained.into_iter().filter_map(|frame| loss_roster_record(
            frame.entry.coordinates.stream, frame.entry.record,
        )).collect())
    }

    async fn chain(&self, chain: [u8; 32], from: Lsn, through: Lsn) -> Result<[u8; 32]> {
        use futures::StreamExt as _;

        let mut chain = chain;
        let mut records = self.db_log.records(from..=through);
        while let Some(record) = records.next().await {
            let (_, bytes) = record.map_err(rtdb_writer::flush::flush_chain_scan_error)?;
            chain = rtdb_fold_core::digest::chain_link(chain, rtdb_log::segment_log::commitment::frame_evidence(&bytes)?.0);
        }
        Ok(chain)
    }

    async fn recover_append(&self, first: Lsn) -> Result<Option<RecoveredAppend>> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        // A group can cross an ordinary segment roll before its last batch becomes unknown.
        // Settle on the stand that cannot send again.
        let from = stand.segment.id;
        let end = match seat.writer.recover_append(&seat.log, from, self.epoch.0).await.map_err(rtdb_log::write_error)? {
            Some(end) => end,
            None if HomeLog::next(self) > first => Lsn(HomeLog::next(self).0 - 1),
            None => return Ok(None),
        };
        self.set_next(next(end)?);
        if let Some(gate) = &self.hold_gate { gate.settle_recovered(end).await?; }
        if self.deadlines.is_some() {
            settle_deadlines(&seat.log).await?;
        }
        let appended = if end < first {
            None
        } else {
            if let Some(archive) = &self.archive {
                archive.keep_committed(seat, Lsn(first.0.saturating_sub(1)), end).await?;
            }
            let (_, seal) = seat.log.seal_holding(end).await.map_err(rtdb_log::log_error)?
                .filter(|(_, seal)| seal.last == end)
                .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The recovered end has no final batch seal"))?;
            Some(HomeAppended { seal: seal.chain, upper: Timestamp::MAX })
        };
        Ok(Some(RecoveredAppend { end, appended }))
    }

    async fn settled_end(&self) -> Result<Lsn> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        if stand.fence_seen() { return Err(rtdb_log::no_writer()); }
        if stand.unknown_seen() {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "Home's log has no recovered end"));
        }
        Ok(Lsn(HomeLog::next(self).0.saturating_sub(1)))
    }

    async fn stream_end_at(&self, shard: ShardId, after: Version, end: Lsn) -> Result<Vec<CommittedFrame>> {
        self.tail_at(shard, after, Version(u64::MAX), end).await
    }

    /// Appends the frames as one ordered group, split only at the keepers' record and byte limits (SHARD-v2 R16). A frame
    /// that edits row deadlines is no group of its own: it sits among its neighbours, each keeper append reserves the
    /// roots it decides over the earlier appends' and settles them in order once acknowledged, as the unsharded writer's
    /// deadline writes do (`DeadlineWriter::append`).
    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        if frames.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Prepare { .. }))) {
            lineage::mark_placed_ever(&self.units, self.db_log.database).await?;
        }
        let first = HomeLog::next(self);
        let mut at = first;
        let mut records = Vec::with_capacity(frames.len());
        let mut carried: Option<Timestamp> = None;
        // Each frame is projected into the owner's reactions at its record offset (SHARD-v2 R73): the owner's own decision,
        // or its share of a cross-shard transaction. Where the custody root holds no enrollment and no frame edits one, the
        // projection matches nothing, and the frames append as they did.
        let mut edited = Vec::with_capacity(frames.len());
        if let Some(sink) = &self.deadlines {
            for frame in &frames {
                if let Some(reporter) = &sink.reporter
                    && !matches!(&frame.record, Record::Shard(ShardRecord::Copy { .. }))
                {
                    rtdb_writer::due::arm_index_stages(reporter.as_ref(), sink.home.0, &frame.record, &frame.sections).await?;
                }
                // The deadlines a frame arms name the shard of its stream as their hint (SHARD-v2 R4). The owner's staged
                // automatic-expiry delta settles under this append's reservation, with the frame (SHARD-v2 R69).
                let Some(shard) = stream_shard(frame.coordinates.stream) else {
                    edited.push(None);
                    continue;
                };
                edited.push(DeadlineEdits::of_owner_frame(&frame.record, &frame.sections, &frame.expiries, &sink.keys, sink.reporter.is_some(), &frame.guarded)?
                    .map(|edits| edits.by_shard(shard)));
            }
            if !edited.iter().flatten().any(DeadlineEdits::has_reaction_edits) && !self.holds_enrollments().await? {
                edited = edited.into_iter().map(|edits| edits.and_then(DeadlineEdits::without_projection)).collect();
            }
        } else {
            edited.resize_with(frames.len(), || None);
        }
        let edits_registry = edited.iter().flatten().any(DeadlineEdits::edits_reaction_registry);
        let gated = self.hold_gate.as_ref().map(|_| HoldGate::classify(frames.iter().map(|frame| {
            rtdb_tx::log_entry::HoldFrame(frame.coordinates.stream, &frame.record, &frame.sections)
        }))).transpose()?;
        let hold_marks = gated.as_ref().map(|_| frames.iter().map(|frame| frame.hold_mask.clone()).collect::<Vec<_>>());
        for frame in frames {
            let mut entry = Entry {
                epoch: self.epoch, record: frame.record, fork: None, sections: frame.sections, witnessed: Vec::new(),
                coordinates: frame.coordinates,
            };
            // R87 X.19, XT-TIME: a Held or holder terminal is sealed at its reserved slot's granted time.
            let prepared = match frame.time {
                Some(time) => self.db_log.encode_timed_xact(at, frame.coordinates, &mut entry, time).await?,
                None => self.db_log.encode_placed(at, frame.coordinates, &mut entry, frame.tenancy).await?,
            };
            carried = entry.witnessed.iter().map(|folded| Timestamp(folded.witness.lo)).chain(carried).max();
            records.push((at, prepared.record));
            at = next(at)?;
        }
        if at == first {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appends no empty group"));
        }
        let last = Lsn(at.0 - 1);
        // §2.10-H.1.2, H.19 U1: the ticket is taken after this group's LSNs are reserved and held until the group is
        // handed to the keeper, never through the witness wait; its release raises `sent_through` to `last`.
        let ticket = if let (Some(gate), Some(gated)) = (&self.hold_gate, gated) {
            let marks = hold_marks.as_ref().expect("classified frames have mark slots");
            match gate.check(&gated, |index, ancestor| marks[index].as_ref().and_then(|mark| mark.newest(ancestor.into_bytes())), last).await? {
                GateCheck::Exempt => None,
                GateCheck::Admitted(ticket) => Some(ticket),
            }
        } else {
            None
        };
        let landed = match (DeadlineBatch::from_frames(edited), &self.deadlines) {
            (Some(batch), Some(sink)) => {
                let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
                // A reservation an earlier append left on the head is decided first: its record landed or, the seat
                // having been taken over, never will.
                settle_deadlines(&seat.log).await?;
                let writer = DeadlineWriter::of_shard(
                    seat, rtdb_store::register::Db(self.db_log.database), sink.home, &sink.objects, &sink.memory, sink.reporter.as_ref(),
                );
                match writer.append(&batch, &records, AppendKind::Other).await {
                    Err(error @ rtdb_writer::writer::row_deadlines::DeadlineAppendFailure::Unsent(_)) => {
                        if let Some(ticket) = ticket { ticket.unsent(); }
                        return Err(attempt_anomaly(error.into_attempt()));
                    }
                    result => result.map_err(|error| attempt_anomaly(error.into_attempt())),
                }
            }
            _ => {
                let pending = loop {
                    match self.db_log.send(records.clone(), AppendKind::Other).await {
                        Ok(Claim::Sent(pending)) => break Ok(pending),
                        Ok(Claim::Busy) => self.db_log.ready().await,
                        Err(error) => break Err(error),
                    }
                };
                let pending = match pending {
                    Ok(pending) => pending,
                    Err(error) => {
                        if let Some(ticket) = ticket { ticket.unsent(); }
                        return Err(segment_log_error(error));
                    }
                };
                drop(ticket);
                // §2.10-H.19 U8: an unknown outcome goes to every caller's SL′ `recover_append` at once, which
                // republishes the lease's sent extent as the recovered end.
                pending.await.map_err(AppendFailure::into_error)
                    .map(|(head, witnessed)| (head, witnessed.map_or(Timestamp::MAX, |witness| Timestamp(witness.hi))))
                    .map_err(segment_log_error)
            }
        };
        if let (Some(gate), Ok((head, _))) = (&self.hold_gate, &landed) { gate.acknowledge(*head); }
        if edits_registry {
            self.forget_enrollments();
        }
        let upper = match landed {
            Ok((head, upper)) if head == last => {
                self.set_next(next(last)?);
                upper
            }
            Ok((head, _)) => {
                self.set_next(next(head)?);
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The log acknowledged another head than home's group"));
            }
            Err(error) => {
                // A committed prefix may remain: the next group starts after whatever the log now holds.
                if let Ok(head) = self.db_log.head().await {
                    self.set_next(next(head)?);
                }
                return Err(error);
            }
        };
        if let Some(lo) = carried {
            let mut folded = self.carried.lock().unwrap_or_else(|error| error.into_inner());
            *folded = Some(folded.map_or(lo, |folded| folded.max(lo)));
        }
        let seat = self.db_log.seat()
            .ok_or_else(rtdb_log::no_writer)?;
        // R79 §3.2: an owner keeps the packs this append made due in its own database's archive before it answers, as home's
        // writer keeps its own after each commit, so a retained cut's owner seal outlives the segment that holds it.
        if let Some(archive) = &self.archive {
            archive.keep_committed(seat, Lsn(first.0 - 1), last).await?;
        }
        let seal = seat.writer.committed_seal(last).await.map_err(|error| segment_log_error(log_error(error)))?;
        Ok(HomeAppended { seal: seal.chain, upper })
    }
}

/// The pool's due of a reaction custody slot's wake at `row` (SHARD-v2 R73), as a handoff reconciling it ends it.
fn reaction_due(row: &RowAddress, armed: rtdb_history::row_deadline::Armed) -> RowDeadlineDue {
    RowDeadlineDue {
        target: rtdb_writer::due::DueTarget::Unsharded, table: row.table.clone(), row_key: row.row_key.clone(),
        role: REACTION_PURPOSE.to_owned(), at_micros: armed.at_micros, event_id: armed.event_id,
    }
}

/// Versions are ordered only within the selected stream. Equal Control versions may commit to different folds.
pub(crate) async fn certificate_in_stream<F, Fut>(
    start: Lsn, end: Lsn, from: rtdb_value::coord::Version, through: rtdb_value::coord::Version,
    selected: impl Fn(rtdb_history::frame_header::FrameStream) -> bool, judge: Option<[u8; 32]>, read: F,
) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>>
where
    F: Fn(Lsn) -> Fut,
    Fut: std::future::Future<Output = Result<Option<rtdb_log::sealed_frame::SealedFrame>>>,
{
    use rtdb_history::frame_header::{ControlKind, FrameHeader};

    let (mut low, mut high) = (start.0, end.0);
    let mut first = None;
    while low <= high {
        let middle = low + (high - low) / 2;
        let mut landed = None;
        for at in middle..=high {
            if let Some(frame) = read(Lsn(at)).await?
                && selected(frame.frame.opening.header.coordinates().stream)
            {
                landed = Some((at, frame));
                break;
            }
        }
        if let Some((at, frame)) = landed {
            if frame.version()? < from {
                let Some(next) = at.checked_add(1) else { break };
                low = next;
                continue;
            }
            first = Some((at, frame));
        }
        high = middle - 1;
    }
    let Some((first_at, first_frame)) = first else { return Ok(None) };
    let mut first_frame = Some(first_frame);
    for at in first_at..=end.0 {
        let Some(frame) = (if at == first_at { first_frame.take() } else { read(Lsn(at)).await? }) else { continue };
        let header = &frame.frame.opening.header;
        if !selected(header.coordinates().stream) {
            continue;
        }
        if frame.version()? > through {
            break;
        }
        if !matches!(header, FrameHeader::Continuing(_)) {
            continue;
        }
        let mark = header.control().filter(|control| control.kind == ControlKind::Mark).map(|control| control.digest);
        if mark == judge {
            return Ok(Some(frame));
        }
    }
    Ok(None)
}

/// A stream's frames read from the seated log where they lie (SHARD-v1 §4, stage-1 tailing): the retained log, decoded
/// frame by frame, keeping the frames of `shard` whose versions fall in `(after, through]`. A stream's frames are in
/// version order along the log (V1), so the tail is too. Trim keeps every shard's replay start (§8), so the frames above
/// a shard's root are retained.
#[async_trait::async_trait]
impl StreamTail for SegmentHomeLog {
    async fn tail(&self, shard: ShardId, after: Version, through: Version) -> Result<Vec<CommittedFrame>> {
        let end = self.db_log.head().await.map_err(segment_log_error)?;
        self.tail_at(shard, after, through, end).await
    }
}

impl SegmentHomeLog {
    async fn tail_at(&self, shard: ShardId, after: Version, through: Version, end: Lsn) -> Result<Vec<CommittedFrame>> {
        let (_, retained) = self.db_log.read_retained(end, |at, bytes| self.db_log.decode(at, bytes)).await?;
        let mut tail = Vec::new();
        for Retained { at, entry, .. } in retained {
            if stream_shard(entry.coordinates.stream) != Some(shard) {
                continue;
            }
            let version = entry.coordinates.version(at)?;
            if after < version && version <= through {
                tail.push(CommittedFrame { version, lsn: at, record: entry.record, sections: entry.sections });
            }
        }
        Ok(tail)
    }
}

fn loss_roster_record(stream: FrameStream, record: Record) -> Option<ShardRecord> {
    match (stream, record) {
        (FrameStream::Control, Record::Shard(record @ (ShardRecord::LossBatch { .. }
            | ShardRecord::LossOwnerDecided { .. } | ShardRecord::FenceIntent { batch: Some(_), .. })))
        | (FrameStream::Home, Record::Shard(record @ (ShardRecord::ShardLossDeclared { batch: Some(_), .. }
            | ShardRecord::Place { .. }))) => Some(record),
        _ => None,
    }
}

/// Home's log held in memory, for one process and its tests: every appended frame at its log position, and a seal
/// that chains each group's coordinates onto the previous seal.
pub struct MemoryHomeLog {
    state: Mutex<MemoryState>,
    /// The keepers' witness `hi` each append takes; `None` witnesses nothing, so every append's `upper` is
    /// `Timestamp::MAX`.
    witness: Option<Arc<dyn Fn() -> Timestamp + Send + Sync>>,
    /// The keepers' newest witnessed lower bound; `None` witnesses nothing, which finds no decision late.
    lower: Option<Arc<dyn Fn() -> Timestamp + Send + Sync>>,
    /// Optional durable census read fence source for tests.
    fence: Option<Arc<dyn Fn() -> Option<Timestamp> + Send + Sync>>,
    /// The row-deadline slots the appended frames settled (R12), as a Logkeeper database's head annex holds them.
    deadlines: MemoryDeadlines,
    /// The deadlines each settled frame's removals ended, in append order.
    cancelled: Mutex<Vec<RowDeadlineDue>>,
    /// The number of frames each append held, in append order.
    appends: Mutex<Vec<usize>>,
    /// The version ceiling on this log's head (R60 RV2), as a Logkeeper database's head annex holds it.
    ceiling: Mutex<Option<Version>>,
    /// Each raise of the ceiling that changed it, in order: the log position the next append started at then, and the
    /// ceiling it raised to.
    ceiling_raises: Mutex<Vec<(Lsn, Version)>>,
    /// The lineage keys its appends project reactions under (SHARD-v2 R73): the in-memory heads' keys unless set.
    keys: LineageKeys,
}

struct MemoryState {
    next: Lsn,
    seal: [u8; 32],
    frames: Vec<(Lsn, LoggedFrame)>,
}

impl MemoryHomeLog {
    /// An empty log whose first append lands at `next`.
    pub fn starting_at(next: Lsn) -> Self {
        Self { state: Mutex::new(MemoryState { next, seal: [0; 32], frames: Vec::new() }), witness: None, lower: None, fence: None,
            deadlines: MemoryDeadlines::default(), cancelled: Mutex::new(Vec::new()), appends: Mutex::new(Vec::new()),
            ceiling: Mutex::new(None), ceiling_raises: Mutex::new(Vec::new()), keys: rtdb_keys::memory::lineage_keys() }
    }

    /// This log, projecting reactions under `keys`, the lineage keys of the database it holds (SHARD-v2 R73).
    pub fn with_lineage_keys(self, keys: LineageKeys) -> Self { Self { keys, ..self } }

    /// The reaction custody slots this log's database holds now, by custody address (SHARD-v2 R73).
    pub fn reaction_slots(&self) -> DeadlineSlots { self.deadlines.reaction_slots() }

    /// The reaction enrollments this log's database's custody holds now (SHARD-v2 R73).
    pub fn reaction_enrollment_set(&self) -> Vec<ReactionEnrollment> { self.deadlines.reaction_enrollments() }

    /// Fires the armed wake of the custody slot at `row` at `at`, as the pool's due runner fires a Logkeeper database's
    /// (SHARD-v2 R73), and answers its event; `None` where the slot holds no armed wake. Test fixture.
    #[cfg(test)]
    pub(crate) fn fire_armed_reaction(&self, row: &RowAddress, at: Timestamp) -> Option<uuid::Uuid> {
        let mut slots = self.deadlines.reaction_slots().remove(row)?;
        let Some(rtdb_history::row_deadline::Slot::Armed(armed)) = slots.get(REACTION_PURPOSE) else { return None };
        slots.fire(REACTION_PURPOSE, armed.event_id, at.0)?;
        self.deadlines.adopt_reactions(&|held| held == row, &std::collections::BTreeMap::from([(row.clone(), slots)]));
        Some(armed.event_id)
    }

    /// The event of the pending firing this log's database's custody slot of the cursor of `interest` at `place` holds now
    /// (SHARD-v2 R73): what a pool read of this database's index answers ([`HomeLog::custody_firing`]).
    pub fn custody_firing_here(&self, interest: uuid::Uuid, place: &[u8]) -> Option<uuid::Uuid> {
        self.deadlines.custody_firing(interest, place)
    }

    /// Fires this log's database's custody slot at `row` armed under `event`, as the pool's fire publishes it (SHARD-v2 R73).
    pub fn fire_reaction(&self, row: &rtdb_history::row_deadline::RowAddress, event: uuid::Uuid, witnessed: Timestamp) -> bool {
        self.deadlines.fire_reaction(row, event, witnessed.0).is_some()
    }

    /// This log, its head carrying the version ceiling `ceiling` already (R60 RV3): as an older home left it.
    pub fn with_version_ceiling(self, ceiling: Version) -> Self {
        *self.ceiling.lock().unwrap_or_else(|error| error.into_inner()) = Some(ceiling);
        self
    }

    /// Each raise of the version ceiling that changed it, in order, with the log position the next append started at
    /// then: a lease Mark appended at or after that position was appended after the raise (R60 RV2).
    pub fn ceiling_raises(&self) -> Vec<(Lsn, Version)> {
        self.ceiling_raises.lock().unwrap_or_else(|error| error.into_inner()).clone()
    }

    /// This log, its keepers' newest witnessed lower bound read from `lower()`.
    pub fn with_lower(self, lower: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self { Self { lower: Some(lower), ..self } }

    /// This log, with a test census read fence callback.
    pub fn with_census_fence(self, fence: Arc<dyn Fn() -> Option<Timestamp> + Send + Sync>) -> Self { Self { fence: Some(fence), ..self } }

    /// An empty log whose first append lands at `next`, each append witnessed at `witness()`.
    pub fn witnessed_by(next: Lsn, witness: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self { witness: Some(witness), ..Self::starting_at(next) }
    }

    /// The row deadlines armed on this log's database now (R12).
    pub fn row_deadlines(&self) -> Vec<RowDeadlineDue> { self.deadlines.armed() }

    /// The automatic expiries this log's database's index holds now, in time order (R69).
    pub fn automatic_expiries(&self) -> Vec<ExpiryDeadline> {
        self.deadlines.fired_expiries(i64::MAX, std::num::NonZeroUsize::MAX, None)
    }

    /// The deadlines the removals of the appended frames ended, in append order (R12).
    pub fn cancelled_deadlines(&self) -> Vec<RowDeadlineDue> {
        self.cancelled.lock().unwrap_or_else(|error| error.into_inner()).clone()
    }

    /// The number of frames each append held, in append order: a deadline-editing frame shares its append with its
    /// neighbours (SHARD-v2 R16).
    pub fn append_sizes(&self) -> Vec<usize> { self.appends.lock().unwrap_or_else(|error| error.into_inner()).clone() }

    /// Every frame appended, at its log position.
    pub fn frames(&self) -> Vec<(Lsn, LoggedFrame)> {
        self.state.lock().unwrap_or_else(|error| error.into_inner()).frames.clone()
    }

    /// Drops every frame at or below `through`, as a trim of the log below a root does.
    pub fn trim_through(&self, through: Lsn) {
        self.state.lock().unwrap_or_else(|error| error.into_inner()).frames.retain(|(at, _)| *at > through);
    }
}

#[async_trait::async_trait]
impl HomeLog for MemoryHomeLog {
    fn next(&self) -> Lsn { self.state.lock().unwrap_or_else(|error| error.into_inner()).next }

    fn witnessed_lower(&self) -> Timestamp { self.lower.as_ref().map_or(Timestamp::MIN, |lower| lower()) }

    async fn commit_time(&self, fallback: Timestamp) -> Result<Timestamp> {
        let witnessed = self.witness.as_ref().map_or(fallback, |witness| witness());
        let fence = self.fence.as_ref().and_then(|fence| fence()).unwrap_or(Timestamp::MIN);
        Ok(witnessed.max(fence))
    }

    async fn census_fence(&self) -> Result<Option<Timestamp>> {
        Ok(self.fence.as_ref().and_then(|fence| fence()))
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        StreamTail::tail(self, shard, after, Version(u64::MAX)).await
    }

    async fn frame_stamp(&self, shard: ShardId, version: Version) -> Result<Option<FrameStamp>> {
        for (at, frame) in self.frames() {
            if stream_shard(frame.coordinates.stream) == Some(shard) && frame.version(at)? == version {
                return Ok(Some(FrameStamp::of(frame.coordinates.stream, frame.time)));
            }
        }
        Ok(None)
    }

    async fn loss_roster_records(&self) -> Result<Vec<ShardRecord>> {
        Ok(self.frames().into_iter().filter_map(|(_, frame)| loss_roster_record(
            frame.coordinates.stream, frame.record,
        )).collect())
    }

    async fn version_ceiling(&self) -> Result<Option<Version>> { Ok(*self.ceiling.lock().unwrap_or_else(|error| error.into_inner())) }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> {
        let mut held = self.ceiling.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(held) = held.filter(|held| *held >= ceiling) {
            return Ok(held);
        }
        *held = Some(ceiling);
        let next = self.state.lock().unwrap_or_else(|error| error.into_inner()).next;
        self.ceiling_raises.lock().unwrap_or_else(|error| error.into_inner()).push((next, ceiling));
        Ok(ceiling)
    }

    async fn moved_slots(&self, moved: &MovedPlaces) -> Result<DeadlineSlots> {
        let mut slots = self.deadlines.moved(&|row| moved.holds(row));
        slots.extend(self.deadlines.reaction_slots().into_iter().filter(|(row, _)| moved.holds_reaction(row)));
        Ok(slots)
    }

    /// Ordinary slots are made the giver's; a reaction custody slot is reconciled with the receiver's own (SHARD-v2 R73).
    async fn adopt_slots(&self, moved: &MovedPlaces, slots: DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> {
        let (ordinary, handed): (DeadlineSlots, DeadlineSlots) = slots.into_iter()
            .partition(|(row, _)| ReactionAddress::parts(&row.row_key).is_none());
        if !lanes.is_empty() {
            return Err(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "The memory log does not carry durable lane partitions"));
        }
        self.deadlines.adopt(&|row| ReactionAddress::parts(&row.row_key).is_none() && moved.holds(row), ordinary);
        self.deadlines.adopt_reactions(&|row| moved.holds_reaction(row), &handed);
        Ok(())
    }

    async fn reaction_enrollments(&self) -> Result<Vec<ReactionEnrollment>> { Ok(self.deadlines.reaction_enrollments()) }

    async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        Ok(self.deadlines.reaction_restore_basis(cut))
    }

    async fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, shard: ShardId) -> Result<()> {
        let _rearmed = self.deadlines.restore_reactions(cut, cap, marker, rtdb_writer::due::DueTarget::Shard(shard));
        Ok(())
    }

    async fn adopt_reaction_enrollments(&self, enrollments: Vec<ReactionEnrollment>) -> Result<()> {
        self.deadlines.adopt_enrollments(enrollments);
        Ok(())
    }

    async fn moved_expiries(&self, moved: &MovedPlaces) -> Result<HandedExpiries> {
        Ok(self.deadlines.moved_expiries(&|expiry| moved.holds_expiry(expiry)))
    }

    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<ErasedReactions>) -> Result<()> {
        for erase in &erased {
            let _armed = self.deadlines.observe_erased(erase, &self.keys, rtdb_writer::due::DueTarget::Shard(shard))?;
        }
        Ok(())
    }

    async fn stage_automatic_expiries(&self, edits: Vec<AutomaticExpiryEdits>) -> Result<()> {
        self.deadlines.stage_automatic(&edits);
        Ok(())
    }

    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&ExpiryDeadline>) -> Result<Vec<ExpiryDeadline>> {
        Ok(self.deadlines.fired_expiries(through.0, limit, after))
    }

    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { Ok(self.deadlines.next_expiry().map(Timestamp)) }

    /// Links each frame's stand-in evidence, a digest of its position, coordinates and record, since a memory log holds
    /// no encoded frame.
    async fn chain(&self, chain: [u8; 32], from: Lsn, through: Lsn) -> Result<[u8; 32]> {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let mut chain = chain;
        for (at, frame) in state.frames.iter().filter(|(at, _)| (from..=through).contains(at)) {
            let mut evidence = Sha256::new();
            evidence.update(at.0.to_be_bytes());
            evidence.update(format!("{:?}|{:?}|{:?}", frame.coordinates, frame.record, frame.sections).as_bytes());
            chain = rtdb_fold_core::digest::chain_link(chain, evidence.finalize().into());
        }
        Ok(chain)
    }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let upper = self.witness.as_ref().map_or(Timestamp::MAX, |witness| witness());
        // The frames' row-deadline edits, the owner's automatic-expiry delta and its reaction projection settle in the append
        // that holds them, in frame order (R12, R69, R73), all or none: a stale cursor guard refuses the append before any of
        // it commits.
        let mut edits = Vec::new();
        for frame in &frames {
            let Some(shard) = stream_shard(frame.coordinates.stream) else { continue };
            if let Some(edited) = DeadlineEdits::of_owner_frame(&frame.record, &frame.sections, &frame.expiries, &self.keys, true, &frame.guarded)? {
                edits.push(edited.by_shard(shard));
            }
        }
        let ended = self.deadlines.settle_all(&edits)?;
        self.appends.lock().unwrap_or_else(|error| error.into_inner()).push(frames.len());
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let mut digest = Sha256::new();
        digest.update(state.seal);
        let mut at = state.next;
        let mut appended = Vec::with_capacity(frames.len());
        for frame in frames {
            frame.version(at)?;
            let FrameCoordinates { stream, offset, ordinal } = frame.coordinates;
            let (shard, epoch, home_epoch) = match stream {
                FrameStream::Home => (0, 0, 0),
                FrameStream::Control => (FrameStream::CONTROL_ORDINAL, 0, 0),
                FrameStream::Shard { shard, epoch, home_epoch } => (shard.get(), epoch, home_epoch),
            };
            for word in [at.0, offset.cast_unsigned(), u64::from(ordinal), u64::from(shard), epoch, home_epoch] {
                digest.update(word.to_be_bytes());
            }
            appended.push((at, frame));
            at = Lsn(at.0.checked_add(1).ok_or_else(|| Anomaly::from_code(crate::errors::LOG_POSITION, "The log position space is exhausted"))?);
        }
        state.seal = digest.finalize().into();
        state.next = at;
        self.cancelled.lock().unwrap_or_else(|error| error.into_inner()).extend(ended);
        state.frames.extend(appended);
        Ok(HomeAppended { seal: state.seal, upper })
    }
}
