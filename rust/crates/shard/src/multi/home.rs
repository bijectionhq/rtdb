//! Home (SHARD-v1 §0, §3, V6, V9, SHARD-v2 §2): the sequencer for every shard, the global records, the placement map,
//! and the one appender of home's log, which holds home's own stream alone.
//!
//! Home is a Monitor Object: its state sits behind one lock that no `await` holds, and an append runs outside it. The
//! submission that finds no append running leads one: it takes every queued submission, checks each batch's epochs, and
//! appends every accepted frame as one group, then answers each batch (group commit). Later submissions queue behind
//! it and the leader drains them too.
//!
//! Every other shard writes its own Logkeeper database ([`crate::OwnLogPort`]): a batch of a shard other than home that
//! reaches home's log is refused [`SHARD_STALE`](crate::SHARD_STALE) and appends nothing (V10). A frame is appended
//! when home's epoch is current (V9) and its version lies above the last one appended for home's stream (V1); otherwise
//! its batch is refused and appends nothing. A frame granted early and appended late lands above its version, so its
//! header carries a negative offset (§11 F2). Within one group the frames are appended in version order.
//!
//! Home's own stream has two submitters: home's writer and the global records home begins itself. Home's writer
//! speculates past an uncommitted global record (V6), so its batch above one waits in home until that record is
//! appended or released, and home's stream stays in version order.
//!
//! V6′ (SHARD-v2 §5, `gate.rs`): a grant to a shard other than home waits while a global record of the visible class is
//! uncommitted: one home began itself ([`Home::begin_global`]), or a version granted to home's own transaction that may
//! write one. A `Place` or a `Stream` holds back only the shards it names, a shard's failover and a retention-only record
//! nobody. Home's own grants never wait on a global, but its global asks wait for a gate window, which opens at most
//! once per `gate_window_gap` rounds. Each committed global record is shipped with the next grant to every shard.
//!
//! V9: a grant or a frame whose `(shard, epoch)` is not the placement map's current one, or whose home epoch is not
//! home's, is refused [`SHARD_STALE`](crate::SHARD_STALE). V9′ (SHARD-v2 §7, `home/failover.rs`) keeps that refusal for
//! new grants and relaxes it for frames the old home granted: they stay valid across a failover under five conditions. A shard's failover is a unilateral `Place` that bumps its
//! epoch ([`Home::fence`]); the old epoch's unwritten versions are holes that need no record.
//!
//! V5: a batch home refuses releases its versions at once, so `last_grant` and completeness go on past them. A
//! submission whose outcome its shard did not learn keeps its versions outstanding until the shard's next frame lands
//! above them, or a fence.
//!
//! `home/own.rs`: a shard's own frames are appended by its own writer; home admits each of its batches before the
//! append and records what landed, grants it versions and times only below the lease of a Mark durable in home's log
//! (V7), and delivers to its writer the frames home owes it.
//!
//! `home/failover.rs`: V9′, the registration round a resumed home runs before it grants anything, and the frames of the
//! old home that stay valid.
//!
//! `home/mark.rs`: the Mark (SHARD-v2 §3), home's completeness record, which carries the lease and each shard's last
//! grant, and replaces the idle markers.

use crate::HeadPlacement as _;
use crate::shard_placement::ShardPlacement;
use crate::write::placement::HeadFold;
use rtdb_fold_persisted::row_deadlines::HandedReactionLanes;
use std::{collections::{BTreeMap, BTreeSet, VecDeque}, future::Future, num::NonZeroU32, sync::{Arc, Mutex, Weak, atomic::AtomicU64}};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard_proof::record::{PlacedRecord as Record, AdoptedTail, ShardRecord};
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::history::{PlaceOwner, PlacedRange};
use rtdb_fold_persisted::sections::HistoryFloorRaised;
use rtdb_value::coord::WriterEpoch;
use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::{error::{Anomaly, Result}, id::Place, coord::Version, timestamp::Timestamp};
use tokio::sync::{Notify, oneshot, watch};

use rtdb_writer::sequencer::{GlobalGate, GrantRequest, Predecessor, Seat, Sequencer, Slots};
use super::{gate::{Armed, Reach}, own::own_log::ShardDatabases};
use crate::OwnerPort as _;
use crate::owner::home::log::{HomeAppended, HomeLog, LoggedFrame};
use crate::{
    Bound, CommittedFrame, FrameBatch, Forwarded, GlobalRecord, GrantAsk, Granted, ReadLeaseGrant, Registration, Reopened, ShardFrame, ShardGrant, ShardPort,
    XactAsk, StreamRound, stale,
};
use super::xacts::{Owed, Predicted, XactEnd, XactLedger};

mod adoption;
mod appender;
mod tenure;
pub use tenure::FenceRead;
pub(crate) use tenure::FenceOpener;
mod cursor_holds;
mod control;
mod commit;
mod grants;
mod drains;
pub(crate) use drains::{PlacementArm, PlacementRequest};
mod failover;
pub(crate) mod flush_mail;
mod handed;
pub(super) mod global;
use global::GlobalPlan;
mod issued;
mod loss;
pub(super) mod loss_batch;
mod mark;
mod named_floors;
mod own;
pub(crate) mod span;
mod read_leases;
pub use read_leases::READ_LEASE_MAX;
mod reservations;
mod restoring;
mod staging_mail;
mod scoped;
mod segments;
#[path = "../owner/home/times.rs"]
mod times;

pub use scoped::ScopedOwed;
pub(crate) use scoped::scoped_owners;

pub use flush_mail::FLUSH_RECHECK;
pub use named_floors::FLOOR_WAIT;
pub use mark::{ATTACH_TTL, Attached, MARK_BACKSTOP, MARK_FULL_EVERY};
pub use own::{LEASE_MICROS, LEASE_VERSIONS, SHARD_LEASE_DUE};
pub use cursor_holds::Standing;
pub use reservations::TurnOrder;
pub use staging_mail::{STAGING_WAIT, StagingWork};

/// Home's runtime for one database: shard 0, the owner of `HOME` and of every global record.
pub struct Home {
    /// Home itself, for the port's calls that begin a global record ([`OwnerPort::reopen`]'s fence).
    this: Weak<Home>,
    log: Arc<dyn HomeLog>,
    stream: FrameCoordinates,
    state: Mutex<HomeState>,
    trim_storage: std::sync::OnceLock<Arc<dyn ShardDatabases>>,
    spans: Arc<span::SpanQueue>,
    principal_marks: super::reads::certified::PrincipalRounds,
    resumed_through: Version,
    /// The number of global records committed, which a gated grant waits on.
    globals_committed: watch::Sender<u64>,
    /// Woken whenever no append is running, for home's own group that must hold the log to itself
    /// ([`Home::append_exclusive`]).
    idle: Notify,
    /// The number of frames home appended on a shard's behalf (SHARD-v1 §6.8), which an idle shard writer folds.
    pushed: watch::Sender<u64>,
    /// Bumped whenever a shard's acknowledgement of home's globals rose ([`Home::await_globals_applied`]).
    applied: watch::Sender<u64>,
    /// `mark_backstop` in microseconds (SHARD-v2 §3): how often a backstop Mark is written while a follower or feed is
    /// attached and some grant is unaccounted for.
    backstop_micros: AtomicU64,
    /// Signalled when a shard seated on another node published a root home's root of roots does not list yet
    /// ([`Home::publish_shard_root`]): the sharded runtime's flush pipeline publishes it ([`Home::roots_unlisted`]).
    roots_due: Arc<Notify>,
    /// The staging-root edits home owes the seats of owners on other nodes (SHARD-v2 R37, R57 §7).
    staging_mail: staging_mail::StagingMail,
    /// The scoped-erase jobs home owes the seats of owners on other nodes, and what the seats answered (SHARD-v2 §5.1 R56).
    /// The flushes home owes the owners whose durable roots must cover a version (SHARD-v2 R60 S3, F2).
    flush_mail: flush_mail::FlushMail,
    /// The named history holds every owner keeps as a durable floor of its own, and which owner took which set (R76).
    named_floors: named_floors::FloorMail,
}

struct HomeState {
    sequencer: Sequencer,
    grant_bounds: crate::multi::monitor::grant_vector::GrantBounds,
    /// The time of the last grant handed out: the database-wide predecessor (SHARD-v1 §5).
    previous: Option<Timestamp>,
    /// The highest keeper-witnessed commit timestamp granted or observed across shards.
    commit_ts: Timestamp,
    /// The fold metadata home keeps of its own global records: the placement map.
    meta: DbHead,
    /// The highest version appended to home's log, of any stream.
    appended: Version,
    /// The last version appended for each stream: the next frame of a stream lies above it (V1).
    streams: BTreeMap<ShardId, Version>,
    /// Versions granted and neither appended nor released, by shard.
    outstanding: BTreeMap<ShardId, BTreeSet<Version>>,
    /// Local lane custody and the detection round from which each resumed lane can be judged.
    owner_intake: BTreeMap<ShardId, failover::OwnerIntake>,
    owner_intake_round: u64,
    /// Home's versions that hold a global record that gates, or may, and have not committed: the V6′ gate, which holds
    /// each shard's grants back by what the record concerns (SHARD-v2 §5).
    armed: Armed,
    drains: drains::Drains,
    /// The global records home began itself ([`Home::begin_global`]) and has not yet appended or released: home's
    /// writer's batches above one of them wait in `deferred`.
    begun: BTreeSet<Version>,
    /// Home's own armed frames whose append's outcome was lost, by version: each stays armed (the gate stays shut) until
    /// home reads its stream back and learns whether the frame landed ([`Home::recover_lost`], V6).
    lost_globals: BTreeMap<Version, LostGlobal>,
    /// R87 X.37.3, SL′: the batches home appended on holders' behalf whose append's outcome its SL′ recovery has not answered.
    /// Their slots stay outstanding and their holders held; the appender appends nothing more until its own `recover_append`
    /// settles them ([`Home::settle_unknown`]), or its successor relearns them (X.37.2). Never read back from a holder's stream.
    unknown_behalf: Vec<UnknownBehalf>,
    /// Committed global records, in version order, until every shard has applied them.
    globals: Vec<GlobalRecord>,
    /// The highest global record each shard has applied, as its last grant ask said.
    globals_applied: BTreeMap<ShardId, Version>,
    /// Each shard's committed frames that it has not yet said it applied.
    forwarded: BTreeMap<ShardId, Vec<CommittedFrame>>,
    /// Submissions waiting for the next group.
    queue: Vec<Queued>,
    /// Home's own submissions that wait for a global record below them, in arrival order.
    deferred: Vec<Queued>,
    appending: bool,
    controls: VecDeque<control::Requested>,
    park_mark: control::ParkMark,
    control_tail: Option<(Version, u32)>,
    tenure_start: Version,
    /// The cross-shard transactions in flight (SHARD-v2 §4).
    xacts: XactLedger,
    span_decisions: BTreeMap<Version, Arc<span::SpanTurn>>,
    /// Stage 2: the version lease, and what home owes the shards that write their own logs (V7, §6.8).
    own: own::OwnStreams,
    /// The Marks home wrote (SHARD-v2 §3).
    marks: mark::MarkLedger,
    /// The issued bounds home asked raised and no durable Mark carries yet (SHARD-v2 R60 §1 F1).
    issued: issued::IssuedLedger,
    /// The retention leases of pinned cuts over owners their reader cannot pin in memory (SHARD-v2 ix-interface 2, A21).
    read_leases: read_leases::ReadLeases,
    retained_owner_floors: BTreeMap<uuid::Uuid, Version>,
    /// The retention change-feed cursors hold across every owner ([`Home::hold_cursor`], SHARD-v2 R62).
    cursors: cursor_holds::CursorHolds,
    /// The system time of each timed grant on the one version line: the time of a pinned cut (SHARD-v2 ix-interface 2, R36).
    times: times::VersionTimes,
    /// The database's reservation book, the one FIFO order of its turns across every owner (SHARD-v2 R40).
    reservations: reservations::Reservations,
    /// The shards that have not registered this home's epoch (SHARD-v2 §7): home grants nothing while one has not.
    registry: failover::Registry,
    /// What a resumed home knows of the old home's grants, which decides the frames it granted before the failover
    /// (SHARD-v2 §7); `None` for a home that resumed over no lease.
    takeover: Option<failover::Takeover>,
    /// The version through which the ledger writer wrote every committed scoped erase's entry and raised the masking mark
    /// (SHARD-v2 §5.1 K8): the owed map starts above it. A reseated home starts at 0 and the writer finds the entries it wrote.
    scoped_marked: Version,
    /// The grant's mark (SHARD-v2 §5.1 K9): the newest entry of the database's own erase ledger home knows the masking mark
    /// passed, which every grant carries ([`Granted::erased_through`]); `None` while home does not know it, and every shard
    /// then reads its ledger again at its append.
    erased_through: Option<Version>,
    /// The write pause of a restore or a declared loss at N > 1 (SHARD-v2 R60 §2 L1, §4 A1): no grant, and no owner's own client
    /// batch above its held cut, until the `Restored` record commits. `None` outside one, and always at N = 1, where no home runs.
    restoring: Option<restoring::Restoring>,
    /// The owners declared lost whose `Restored` has not committed (SHARD-v2 R60 L1, L2), by shard.
    declared: BTreeMap<ShardId, loss::DeclaredOwnerLoss>,
    /// An owner in this roster can be barred or unbarred only by the loss procedure.
    loss_epochs: BTreeMap<ShardId, (u64, uuid::Uuid)>,
    loss_refuted_fences: BTreeSet<ShardId>,
    /// The owners past X8 (SHARD-v2 R60 M2): an open cross-shard transaction waited on each past `slot_window_max`. Home begins
    /// no gating global that would wait on an undecided `Xact` naming one, and withdraws one already armed. Cleared by the
    /// owner's failover or its succession.
    unreachable: BTreeSet<ShardId>,
    /// The owners' client versions whose acknowledgement the pause holds at admission until its cut is fixed (SHARD-v2 R60 L1).
    held: BTreeSet<(ShardId, Version)>,
    fences: tenure::FenceOpen,
}

/// A restore or placement record refused because a participant it involves has an open cross-shard transaction: it
/// lands after the participant's copy, never inside the transaction ([`Home::begin_global_after_slot`], A20).
pub const HOME_SLOT_HELD: &str = "rtdb.shard/home-slot-held";

/// Whether `error` is [`HOME_SLOT_HELD`].
fn is_home_slot_held(error: &Anomaly) -> bool { error.code == crate::errors::HOME_SLOT_HELD }

fn home_slot_held() -> Anomaly {
    Anomaly::from_code(crate::errors::HOME_SLOT_HELD, "A restore or placement change waits for the ending of the open slot that holds home")
}

impl HomeState {
    /// Whether a grant to a shard other than home is held by work in flight: a gate window would hold it back.
    fn others_busy(&self) -> bool {
        self.outstanding.iter().any(|(shard, versions)| *shard != ShardId::HOME && !versions.is_empty())
    }

    /// Whether a visible-class global may be granted now (SHARD-v2 §5): it joins the open gate window, or opens one
    /// once the gap after the last has passed.
    fn window_may_open(&self) -> bool { self.armed.may_open(self.others_busy()) }

    /// Forgets home's versions that will not be appended now: the gate and the begun records no longer wait on them.
    /// Returns whether a begun record left, so that a deferred submission may go on.
    fn settle_home(&mut self, versions: impl IntoIterator<Item = Version>) -> bool {
        let begun = self.begun.len();
        for version in versions {
            self.armed.remove(&version);
            self.drains.settle(version);
            self.begun.remove(&version);
        }
        self.refresh_erase_turns();
        self.begun.len() != begun
    }

    /// Records that `batch`, which home owed `batch.shard` and appends or mails on its behalf, was refused, or read back as not
    /// landed. A copy is owed again ([`XactLedger::refused`]). R87 X.19, SL′, X.25.2: a reserved `Held` or terminal whose seat
    /// still holds the epoch the take reserved it under keeps its slot OUTSTANDING, so the holder stays incomplete below it and
    /// its frame is owed again at the same slot and time ([`XactLedger::reslot`]); nothing of the holder's lies above an
    /// unlanded reserved slot (V1-H), so its stream ends below it. Returns every other version of the batch, which the caller
    /// releases, and whether the owed frames are retried at once.
    fn refuse_owed(&mut self, batch: &FrameBatch) -> (Vec<Version>, bool) {
        let current = Home::seat_epoch(self, batch.shard) == Some(batch.epoch);
        let mut released = Vec::new();
        let mut retry = false;
        let mut reslotted: Option<Version> = None;
        for frame in &batch.frames {
            retry |= self.xacts.refused(batch.shard, &frame.record);
            match current.then(|| self.xacts.reslot(batch.shard, batch.epoch, frame.version, &frame.record)).flatten() {
                Some(again) => {
                    retry |= again;
                    self.outstanding.entry(batch.shard).or_default().insert(frame.version);
                    reslotted = Some(reslotted.map_or(frame.version, |lowest| lowest.min(frame.version)));
                }
                None => released.push(frame.version),
            }
        }
        if let Some(lowest) = reslotted
            && let Some(head) = self.streams.get_mut(&batch.shard)
            && *head >= lowest
        {
            *head = Version(lowest.0.saturating_sub(1));
        }
        (released, retry)
    }

    /// Forgets the begun records at `versions` and leaves the gate as it is: a begun record whose append's outcome was
    /// lost no longer defers home's own batches above it, but stays armed until home learns whether it landed
    /// ([`Self::recovered_global`]). Returns whether a begun record left.
    fn settle_begun(&mut self, versions: impl IntoIterator<Item = Version>) -> bool {
        let begun = self.begun.len();
        for version in versions {
            self.begun.remove(&version);
        }
        self.begun.len() != begun
    }

    /// Folds what a frame of home's own stream changes in home's metadata once it landed: the schema admission it
    /// carries, a `Place` into the placement map, stage 2's records and the version lease, and a restore's cap into the
    /// predecessor. Returns whether it is a stage-2 record, which wakes a waiting grant.
    fn fold_home_meta(&mut self, version: Version, lsn: Lsn, record: &Record, sections: &rtdb_history::Entry) -> bool {
        match admit_lazy_schemas(self.meta.clone(), sections) {
            Ok(meta) => self.meta = meta,
            Err(error) => tracing::error!(%error, "Home's log holds a schema admission its inventory refuses"),
        }
        if let Record::Shard(place @ ShardRecord::Place { .. }) = record {
            match self.meta.fold_shard_record(place, version.0) {
                Ok(meta) => self.meta = meta,
                Err(error) => tracing::error!(%error, "Home's log holds a Place its placement map refuses"),
            }
        }
        // Stage 2's versioned placement records (SHARD-v1 §9).
        let mut stage_2_record = false;
        if let Record::Shard(stage_2 @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
            | ShardRecord::Adoption { .. } | ShardRecord::ScanCovered { .. }
            | ShardRecord::CutoverChecked { .. })) = record {
            match self.meta.fold_shard_record(stage_2, version.0) {
                Ok(meta) => self.meta = meta,
                Err(error) => tracing::error!(%error, "Home's log holds a stage-2 record its placement map refuses"),
            }
            stage_2_record = true;
        }
        if let Record::Reservation(record) = record {
            match self.meta.fold_reservation(record) {
                Ok(meta) => self.meta = meta,
                Err(error) => tracing::error!(%error, "Home's log holds a reservation its register refuses"),
            }
            stage_2_record = true;
        }
        // SHARD-v2 R60 L1, L2: a declared loss enters the pause; a succession moves the shard to its successor and decides its
        // transactions above the cut undone.
        if let Record::Shard(loss @ (ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. })) = record {
            // R79 §3.1: both are trail leaves of the fold, so home's map folds both as every replay of its log does.
            match self.meta.fold_shard_record(loss, version.0) {
                Ok(meta) => self.meta = meta,
                Err(error) => tracing::error!(%error, "Home's log holds a loss record its placement map refuses"),
            }
            self.fold_loss(loss);
            stage_2_record = true;
        }
        if sections.section(<rtdb_fold_persisted::history::FenceEdits as rtdb_value::schema::Schema>::NAME).is_some() {
            self.fences.edited_at(version);
        }
        if let Ok(Some(restored)) = restored_section(sections) {
            self.fences.restored_at(version);
            let cap = Timestamp(restored.cap);
            self.previous = Some(self.previous.map_or(cap, |previous| previous.max(cap)));
            // SHARD-v2 R60 §3: the restore fences the reservation book at its own record, as every replay does.
            self.meta = crate::head_extension::fold_restored(self.meta.clone(), rtdb_fold_persisted::HeadRestore {
                marker: version, cap: restored.position, cap_time: cap, home_position: Some(rtdb_value::coord::Lsn(lsn.0)),
            });
            if let Some(fence) = self.meta.reservation_register().reservation_fence() {
                self.reservations.restored(fence);
            }
        }
        if let Err(error) = fold_history_floor(&mut self.meta, version, sections) {
            tracing::error!(%error, "Home's log holds a history floor raise its metadata refuses");
        }
        self.refresh_erase_turns();
        stage_2_record
    }

    fn fold_placed_tables(&mut self, version: Version, tables: Option<BTreeSet<u32>>) {
        if let Some(tables) = tables {
            let placement = self.meta.shard_placement().with_placed_tables(tables, version.0);
            self.meta = self.meta.with_shard_placement(placement);
        }
    }

    fn apply_reconciliation(&mut self, outcome: super::lost_xact::Reconciliation) {
        use super::lost_xact::Reconciliation;
        match outcome {
            Reconciliation::Global { version, landed } => self.recovered_global(version, landed),
            Reconciliation::Unresolved => {}
        }
    }

    /// R87 X.37.3, SL′: settles the frames home appended on holders' behalf whose append's outcome was unknown, against `end`,
    /// the installed end its own SL′ recovery answered after fencing the stand that appended them. A frame at or below `end`
    /// landed: it is folded as an appended one is, and the holder's terminal or `Held` is reported. One above `end` never will
    /// land: it is owed again as a refused one is ([`Self::refuse_owed`]), at its reserved slot while the seat keeps the epoch
    /// the take reserved under. Home never reads the holder's stream back for either. Returns whether a landed frame is
    /// pushed to its holder; the caller drains what is owed again with its next group.
    fn settle_unknown_behalf(&mut self, end: Lsn) -> bool {
        let mut pushed = false;
        for UnknownBehalf { batch, lsns } in std::mem::take(&mut self.unknown_behalf) {
            let shard = batch.shard;
            let mut unlanded = Vec::new();
            for (frame, lsn) in batch.frames.iter().zip(lsns) {
                if lsn > end {
                    unlanded.push(frame.clone());
                    continue;
                }
                self.appended = self.appended.max(frame.version);
                let head = self.streams.entry(shard).or_insert(frame.version);
                *head = (*head).max(frame.version);
                self.passed(shard, frame.version);
                self.land_xact(shard, &frame.record);
                self.forwarded.entry(shard).or_default().push(CommittedFrame {
                    version: frame.version, lsn, record: frame.record.clone(), sections: frame.sections.clone(),
                });
                pushed = true;
            }
            if !unlanded.is_empty() {
                let (released, _) = self.refuse_owed(&FrameBatch { frames: unlanded, released: Vec::new(), ..batch });
                if let Some(outstanding) = self.outstanding.get_mut(&shard) {
                    for version in &released {
                        outstanding.remove(version);
                    }
                }
            }
        }
        pushed
    }

    /// Home learned the outcome of its lost frame at `version` ([`Home::recover_lost`]): `landed` is the frame read
    /// back, or `None` where it never landed. A landed one is folded as an appended frame is and, when it ships, joins
    /// the shipped list in version order; either way the version leaves the gate (V6).
    fn recovered_global(&mut self, version: Version, landed: Option<CommittedFrame>) {
        let Some(lost) = self.lost_globals.remove(&version) else { return };
        if let Some(frame) = landed {
            self.fold_placed_tables(global::placement_version(version, &frame.record), lost.placed_tables);
            if let Some(takeover) = self.takeover.as_mut() {
                takeover.committed(version);
            }
            self.fold_home_meta(version, frame.lsn, &frame.record, &frame.sections);
            if ships_to_shards(&frame.record, &frame.sections) && !self.globals.iter().any(|global| global.version == version) {
                let at = self.globals.partition_point(|global| global.version < version);
                self.globals.insert(at, GlobalRecord { version, record: frame.record, sections: frame.sections });
            }
        }
        self.settle_home([version]);
    }

    /// Records that `shard`'s stream holds a frame at `version`: that version is written, and every lower version the
    /// shard was granted and left unwritten is a hole, since home appends a stream's frames only above its last (V1).
    /// A submission whose outcome its shard did not learn keeps its versions outstanding until then, or until a fence.
    /// Returns whether a begun record of home's left, so that a deferred submission may go on.
    fn passed(&mut self, shard: ShardId, version: Version) -> bool {
        let Some(outstanding) = self.outstanding.get_mut(&shard) else { return false };
        let above = outstanding.split_off(&Version(version.0.saturating_add(1)));
        let holes = std::mem::replace(outstanding, above);
        shard == ShardId::HOME && self.settle_home(holes.into_iter().filter(|hole| *hole < version))
    }

    /// Moves every deferred submission back to the head of the queue, to be checked again by the next group.
    fn requeue_deferred(&mut self) {
        if !self.deferred.is_empty() {
            let queued = std::mem::take(&mut self.queue);
            self.queue = std::mem::take(&mut self.deferred);
            self.queue.extend(queued);
        }
    }
}

/// A frame of home's own stream that may gate and whose append's outcome was lost: where home reads it back from.
struct LostGlobal {
    /// The head of home's stream before the group that held the frame: the read back starts above it.
    after: Version,
    placed_tables: Option<BTreeSet<u32>>,
}

/// R87 X.37.3: a batch home appended on its holder's behalf in a group whose append's outcome is unknown, with the log position
/// each of its frames took in that group, in frame order.
struct UnknownBehalf {
    batch: FrameBatch,
    lsns: Vec<Lsn>,
}

struct Queued {
    batch: FrameBatch,
    reply: oneshot::Sender<Result<Option<Bound>>>,
    /// Home appends the batch on its shard's behalf (SHARD-v2 §4 X4): a participant's cross-shard copy.
    on_behalf: bool,
    fence_read: Option<FenceRead>,
}

/// A global record home began and has not yet appended: until [`PendingGlobal::commit`] or a drop, no grant to
/// another shard passes its version (V6).
pub struct PendingGlobal {
    home: Arc<Home>,
    version: Version,
    record: Option<Record>,
    sections: rtdb_history::Entry,
    /// Whether the record gates grants (V6): its append then waits until every `Xact` below its version is decided
    /// (SHARD-v2 §1, A20).
    gate: bool,
}

impl PendingGlobal {
    /// A global record of home's stream at `version`, taken already, that gates nothing: a Mark.
    pub(crate) fn of(home: Arc<Home>, version: Version, record: Record) -> Self {
        Self { home, version, record: Some(record), sections: rtdb_history::Entry::default(), gate: false }
    }

    pub fn version(&self) -> Version { self.version }

    /// Appends the record at its version and ships it to every shard with their next grant.
    pub async fn commit(self) -> Result<Bound> {
        self.commit_ordered(None).await
    }

    async fn commit_ordered(mut self, fence_read: Option<FenceRead>) -> Result<Bound> {
        // SHARD-v2 R60 R1: a loss record gates grants but never waits on A20, since it decides what A20 waits for.
        let a20 = self.waits_on_a20();
        // R60 M2: a global withdrawn while it waits (an undecided `Xact` below it names an owner past X8) is dropped here with its
        // record still held, so `Drop` releases its version as a hole and disarms its gate; it is retried after the declaration.
        if a20 {
            self.home.decided_below(self.version).await?;
        }
        let record = self.record.take().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A global record commits once"))?;
        let sections = std::mem::take(&mut self.sections);
        let epoch = self.home.home_epoch();
        let batch = FrameBatch { terms: Default::default(),
            shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch,
            frames: vec![crate::ShardFrame::record(self.version, record).with_sections(sections)], released: Vec::new(),
        };
        let landed = self.home.submit_ordered(batch, fence_read).await.and_then(|bound| bound
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A global record's submission appends it")));
        // R79 §3.1: a Mark waits for every global of home's below it to fold; this one landed or failed.
        self.home.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        landed
    }
}

impl Drop for PendingGlobal {
    fn drop(&mut self) {
        if self.record.is_some() {
            self.home.release(ShardId::HOME, &[self.version]);
            self.home.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
    }
}

mod resume;
pub use resume::HomeResume;
use resume::admit_lazy_schemas;

/// `sections` with the chain of the `RootPublish` it carries set to `sealed`, as home seals a closing root; any other
/// entry is kept as it is.
fn sealed_root(sections: rtdb_history::Entry, sealed: [u8; 32]) -> Result<rtdb_history::Entry> {
    match sections.decode_section::<rtdb_fold_persisted::sections::RootPublish>()? {
        Some(rtdb_fold_persisted::sections::RootPublish(mut publish)) => {
            publish.chain = sealed;
            rtdb_history::Entry::single(&rtdb_fold_persisted::sections::RootPublish(publish))
        }
        None => Ok(sections),
    }
}

/// Decodes the restore timestamp cap from a Pass B `Restored` section, if present.
pub(crate) fn restored_cap(sections: &rtdb_history::Entry) -> Result<Option<Timestamp>> {
    Ok(restored_section(sections)?.map(|restored| Timestamp(restored.cap)))
}

/// Decodes a Pass B `Restored` section, if present.
fn restored_section(sections: &rtdb_history::Entry) -> Result<Option<rtdb_history::lineage::Restored>> {
    let Some(section) = sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME) else {
        return Ok(None);
    };
    Ok(Some(section.decode()?))
}

/// Whether home's record `record` / `sections` is one every shard folds (V6): a record that gates other shards' grants
/// ([`rtdb_tx::log_entry::gates_shard_grants`]), a transaction a shard's replay folds without its gating a grant, such
/// as a retention-only one ([`rtdb_tx::log_entry::folds_on_shards`]), so a live shard folds exactly what its replay
/// folds, or one of stage 2's `Prepare`, `Stream` and `Mark`, which every replay of home's log folds into the
/// placement map, whatever its scope (SHARD-v1 §9, V7), so a writer's root names the map a replay of it rebuilds.
pub(crate) fn ships_to_shards(record: &Record, sections: &rtdb_history::Entry) -> bool {
    if matches!(record, Record::Reservation(_) | Record::Shard(ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. })) {
        return true;
    }
    if matches!(record, Record::Shard(ShardRecord::ScanCovered { .. })) {
        return true;
    }
    // A `ScopedGrant` is home's own: no shard folds the entries home owes (SHARD-v2 §5.1 K7). So is a declared loss (SHARD-v2 R60
    // L1), whose pause is home's; its succession moves a shard's stream and epoch, which every placement map folds.
    if matches!(record, Record::Shard(ShardRecord::ScopedGrant { .. } | ShardRecord::ShardLossDeclared { .. })) {
        return false;
    }
    // R79 §3.2: the owner segment index is home's own; no shard folds it.
    if matches!(record, Record::Shard(ShardRecord::OwnerSegment { .. })) {
        return false;
    }
    if matches!(record, Record::Shard(ShardRecord::ShardSuccession { .. })) {
        return true;
    }
    // SHARD-v2 R60 P1 K-a: every owner folds the settled carries at the record's version, gating no grant.
    if sections.section(<rtdb_fold_persisted::history::CarriesFolded as rtdb_value::schema::Schema>::NAME).is_some() {
        return true;
    }
    let Ok(entry) = probe(record, sections) else { return true };
    rtdb_tx::log_entry::gates_shard_grants(&entry, &rtdb_shard_proof::PlacedRecordFacts).unwrap_or(true) || rtdb_tx::log_entry::folds_on_shards(&entry, &rtdb_shard_proof::PlacedRecordFacts).unwrap_or(true)
}

/// Whether `sections` carry a `HistoryFloorRaised` (SHARD-v2 A13): the visible-class global a shard acknowledges.
pub(crate) fn floor_raised(sections: &rtdb_history::Entry) -> bool {
    sections.section(<HistoryFloorRaised as rtdb_value::schema::Schema>::NAME).is_some()
}

fn fold_history_floor(meta: &mut DbHead, version: Version, sections: &rtdb_history::Entry) -> Result<()> {
    if let Some(section) = sections.section(<HistoryFloorRaised as rtdb_value::schema::Schema>::NAME) {
        *meta = meta.fold_control_with(section, version.0, &crate::PlacedHead)?;
    }
    Ok(())
}

/// `record` / `sections` as an entry a classifier reads.
fn probe(record: &Record, sections: &rtdb_history::Entry) -> Result<rtdb_log::segment_log::Entry<rtdb_format::log_record::ContinuingRecord>> {
    Ok(rtdb_log::segment_log::Entry {
        epoch: WriterEpoch(1),
        record: record.encode_opaque()?,
        fork: None,
        sections: sections.clone(),
        witnessed: Vec::new(),
        coordinates: FrameCoordinates::default(),
    })
}

/// Whom home's record `record` / `sections` holds back until it commits (SHARD-v2 §5, V6′), `None` where it holds
/// nobody back.
///
/// - A record of the visible class (a definition, custody revocation, `Restored`, erase or masking record) holds back
///   every shard other than home.
/// - A `Place` holds back only the shard it gives to and the owners of the ranges it moves, a `Stream` and a `Prepare`
///   only the shard they name.
/// - A shard's failover, the `Place` that bumps its epoch over the ranges it holds, holds nobody back.
/// - A record that only retention changes, and the version lease, hold nobody back (A21).
pub(crate) fn reach_of(placement: &ShardPlacement, record: &Record, sections: &rtdb_history::Entry) -> Option<Reach> {
    match record {
        Record::Shard(ShardRecord::Place { places, shard, epoch, .. }) => {
            // A failover names the cells the shard holds, compared as joined ranges (SHARD-v2 R57 §2).
            let named: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
            if placement.epoch(*shard).is_some_and(|current| current.checked_add(1) == Some(*epoch))
                && PlacedRange::coalesced(&placement.ranges_of(*shard)) == PlacedRange::coalesced(&named)
            {
                return None;
            }
            let givers = named.iter().flat_map(|range| placement.range_owners(range));
            Some(Reach::Shards(std::iter::once(*shard).chain(givers).filter(|shard| *shard != ShardId::HOME).collect()))
        }
        Record::Shard(ShardRecord::Stream { shard, .. } | ShardRecord::Prepare { shard, .. }) => Some(Reach::Shards(BTreeSet::from([*shard]))),
        // SHARD-v2 R60 L1, L2: a declared loss and its succession gate every shard's grants, and wait on no A20.
        Record::Shard(ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. }) => Some(Reach::Visible),
        Record::Shard(_) => None,
        _ => probe(record, sections).and_then(|entry| rtdb_tx::log_entry::gates_shard_grants(&entry, &rtdb_shard_proof::PlacedRecordFacts)).unwrap_or(true).then_some(Reach::Visible),
    }
}

/// The native end sealed in an independent owner's database after Home barred its placement epoch.
pub(in crate::multi) struct SealedOwnerEnd {
    shard: ShardId,
    epoch: u64,
    database: uuid::Uuid,
    reader: Arc<dyn HomeLog>,
    installed_end: Lsn,
}

impl Home {
    /// Home over `log` under the writer epoch `home_epoch`, after the version `last` its log already holds, with the
    /// fold metadata `meta` of its head (its placement map) and its stream map `stream`: a home whose log holds no frame
    /// of another stream and no transaction above `last`.
    pub fn new(log: Arc<dyn HomeLog>, stream: FrameCoordinates, home_epoch: WriterEpoch, last: Version, meta: DbHead) -> Arc<Self> {
        Self::open(log, stream, home_epoch, meta, HomeResume::after(last, None))
    }

    /// A new or reseated home over a log that already holds frames (SHARD-v1 §9 "Home dies", stage 1): its sequencer
    /// resumes above the maximum `(v, t)` of `resume`, each stream after its last version, and it ships `resume`'s
    /// global records to every shard that has not applied them. `home_epoch` must be at least every home epoch the log
    /// names, and above them for a home that takes over from another, so that every grant and frame of the old home is
    /// refused (V9); [`HomeResume::home_epoch`] is the highest the log names.
    pub fn resuming(log: Arc<dyn HomeLog>, stream: FrameCoordinates, home_epoch: WriterEpoch, meta: DbHead, resume: HomeResume) -> Result<Arc<Self>> {
        if home_epoch.0 < resume.home_epoch {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, format!(
                "Home resumes under home epoch {}, below the home epoch {} its log names", home_epoch.0, resume.home_epoch,
            )));
        }
        Ok(Self::open(log, stream, home_epoch, meta, resume))
    }

    fn open(log: Arc<dyn HomeLog>, stream: FrameCoordinates, home_epoch: WriterEpoch, meta: DbHead, resume: HomeResume) -> Arc<Self> {
        let HomeResume { last, last_time, last_commit_ts, stream: home_stream, control_tail, globals, xacts, gating, erased_through, .. } = resume;
        let mut fences = tenure::FenceOpen::new(meta.fence_incarnation());
        fences.restored_at(Version(meta.shard_placement().mark_fold_state().incarnation().marker_version));
        // SHARD-v2 §5.1 K8: every scoped grant the log recorded is a scoped transaction, decided by its `Xact` or voided by its
        // coordinator's installed end; a successor rebuilds them before it raises any mark.
        let mut xacts = xacts;
        for (&v, grant) in meta.shard_placement().unit_scopes().grants() {
            xacts.restore_scoped(Version(v), grant);
        }
        // V7: a home over a log whose Marks hold a version lease resumes above both its bounds, since a shard writing its own
        // log may hold any version and time below them, and takes no such shard as complete through the old lease
        // until its stream holds a frame above it. It writes a lease of its own before granting any such shard.
        let lease = meta.shard_placement().lease();
        let last = lease.map_or(last, |lease| last.max(Version(lease.through_version)));
        // HC3′: replay checks a committed Mark header against the floor its record carries.
        // A checkpoint retains that same floor when the Control frame has been trimmed.
        let last_time = last_time.into_iter()
            .chain(lease.map(|lease| Timestamp(lease.through_micros)))
            .chain(meta.shard_placement().mark_time_floor().map(Timestamp))
            .chain(meta.shard_placement().xact_cutover().map(|(_, time)| time))
            .chain(meta.witnessed_lo())
            .max();
        let commit_ts = meta.census_fold().moment_time().max(last_commit_ts);
        let meta_mark_w = meta.shard_placement().mark_w().unwrap_or(0);
        // SHARD-v2 §7: a resumed home registers no grant until every shard that writes its own log has registered its
        // epoch or been failed over, and decides the frames the old home granted against the lease it resumed above.
        let awaiting: BTreeSet<ShardId> = {
            let placement = meta.shard_placement();
            placement.own_streams().map(|(shard, _)| shard)
                .filter(|shard| placement.epoch(*shard).is_some() && !placement.ranges_of(*shard).is_empty()).collect()
        };
        // SHARD-v2 §7 condition 4, A21: a gating global above the stream's installed end may still land, so it keeps the
        // gate shut, as a lost append does, until home reads its stream back ([`Home::recover_lost`]). One below the
        // end never lands: home appends a stream only in version order (V1). Either way no frame above it is valid.
        let installed = home_stream.unwrap_or(Version(0));
        let mut armed = Armed::default();
        let mut lost_globals = BTreeMap::new();
        for version in gating.iter().copied().filter(|version| *version > installed) {
            armed.insert(version, Reach::Visible);
            lost_globals.insert(version, LostGlobal { after: installed, placed_tables: None });
        }
        let takeover = lease.map(|lease| failover::Takeover::new(Version(lease.through_version), Timestamp(lease.through_micros), gating));
        let unknown_through = match lease {
            Some(lease) => meta.shard_placement().own_streams().map(|(shard, _)| (shard, Version(lease.through_version))).collect(),
            None => BTreeMap::new(),
        };
        let mut grant_bounds = crate::multi::monitor::grant_vector::GrantBounds::default();
        grant_bounds.note(ShardId::HOME, last);
        for shard in meta.shard_placement().shards() {
            grant_bounds.note(shard, last);
        }
        let cursors = cursor_holds::CursorHolds::resumed(meta.pins());
        // R76: the named holds the head holds live, stamped at the newest version home resumes above, which every owner takes again.
        let named_floors = named_floors::FloorMail::resumed(crate::NamedFloors::of(&meta, last));
        // R40, V9′: the book is rebuilt from the turns the log's records hold live (a ticket the old home issued is honoured), and its
        // sequence resumes above the newest durable bound and every turn, so no ticket names two reservations.
        let issued_floor = meta.shard_placement().lease().map_or(0, |lease| lease.through_reservation);
        let reservations = reservations::Reservations::resumed(meta.reservation_register(), issued_floor);
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            log,
            stream,
            spans: span::SpanQueue::new(),
            principal_marks: Default::default(),
            resumed_through: last,
            trim_storage: std::sync::OnceLock::new(),
            state: Mutex::new(HomeState {
                sequencer: Sequencer::home(home_epoch, last),
                grant_bounds,
                previous: last_time,
                commit_ts,
                meta,
                appended: last,
                streams: home_stream.map(|version| (ShardId::HOME, version)).into_iter().collect(),
                outstanding: BTreeMap::new(),
                owner_intake: BTreeMap::new(),
                owner_intake_round: 0,
                armed,
                drains: drains::Drains::default(),
                begun: BTreeSet::new(),
                lost_globals,
                unknown_behalf: Vec::new(),
                globals,
                globals_applied: BTreeMap::new(),
                forwarded: BTreeMap::new(),
                queue: Vec::new(),
                deferred: Vec::new(),
                appending: false,
                controls: VecDeque::new(),
                park_mark: control::ParkMark::Open,
                control_tail,
                tenure_start: Version(last.0.saturating_add(1)),
                xacts,
                span_decisions: BTreeMap::new(),
                own: own::OwnStreams { unknown_through, ..Default::default() },
                marks: mark::MarkLedger::resumed(Version(meta_mark_w)),
                issued: issued::IssuedLedger::default(),
                read_leases: read_leases::ReadLeases::default(),
                retained_owner_floors: BTreeMap::new(),
                cursors,
                times: times::VersionTimes::default(),
                registry: failover::Registry::seeded(awaiting),
                reservations,
                takeover,
                scoped_marked: Version(0),
                erased_through,
                restoring: None,
                declared: BTreeMap::new(),
                loss_epochs: BTreeMap::new(),
                loss_refuted_fences: BTreeSet::new(),
                unreachable: BTreeSet::new(),
                held: BTreeSet::new(),
                fences,
            }),
            globals_committed: watch::channel(0).0,
            idle: Notify::new(),
            pushed: watch::channel(0).0,
            applied: watch::channel(0).0,
            backstop_micros: AtomicU64::new(u64::try_from(MARK_BACKSTOP.as_micros()).unwrap_or(u64::MAX)),
            roots_due: Arc::new(Notify::new()),
            staging_mail: staging_mail::StagingMail::default(),
            flush_mail: flush_mail::FlushMail::default(),
            named_floors,
        })
    }

    pub(crate) fn admit_span(&self, principal: [u8; 32]) -> Result<Arc<span::SpanTurn>> {
        let turn = self.spans.admit(principal)?;
        if self.lock().xacts.undecided_through(self.resumed_through) {
            return Err(span::busy());
        }
        Ok(turn)
    }

    pub fn home_epoch(&self) -> WriterEpoch { self.lock().sequencer.home_epoch() }

    /// The version of the newest global record home still holds for its shards, `Version(0)` once every shard has
    /// acknowledged them all.
    pub fn last_global(&self) -> Version { self.lock().globals.last().map_or(Version(0), |global| global.version) }

    /// The shards other than home that hold a range and have not acknowledged folding home's globals through `through`.
    pub fn unacknowledged(&self, through: Version) -> Vec<ShardId> {
        let state = self.lock();
        state.meta.shard_placement().shards()
            .filter(|shard| *shard != ShardId::HOME && !state.meta.shard_placement().ranges_of(*shard).is_empty())
            .filter(|shard| state.globals_applied.get(shard).copied().unwrap_or(Version(0)) < through)
            .collect()
    }

    /// Whether home holds a global record `shard` has not acknowledged: its lane then catches up on home's next push,
    /// as it does for a frame home owes it, so an idle shard folds a raise at once.
    pub fn owes_globals(&self, shard: ShardId) -> bool {
        let state = self.lock();
        shard != ShardId::HOME
            && state.globals.last().is_some_and(|last| last.version > state.globals_applied.get(&shard).copied().unwrap_or(Version(0)))
    }

    /// Waits until every shard other than home that holds a range acknowledged folding home's globals through `through`
    /// (SHARD-v2 A13): what answers a history floor raise. The wait is bounded by `patience`, the detection interval
    /// (§7): a shard silent that long is failed over by the detector and its successor folds the raise before it
    /// serves, and this call is refused Busy [`rtdb_writer::errors::FLOOR_UNACKED`] naming the first such shard; a repeat of
    /// the raise finishes it.
    pub async fn await_globals_applied(&self, through: Version, patience: std::time::Duration) -> Result<()> {
        self.wait_for_owner_globals(through, patience, |shard| {
            Anomaly::from_code(rtdb_writer::errors::FLOOR_UNACKED,
                "A shard did not acknowledge folding the history floor raise within the detection interval")
                .with_context("shard", shard.0.into())
        }).await
    }

    /// A sharded restore answers after every seated owner applies its record, including the ROW deadline rewind (R60 §3, S2).
    pub(crate) async fn await_restore_applied(&self, marker: Version, patience: std::time::Duration) -> Result<()> {
        self.wait_for_owner_globals(marker, patience, |shard| {
            Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
                "An owner did not acknowledge applying the restore within the detection interval")
                .with_context("shard", shard.0.into()).with_context("restore", marker.0.into())
        }).await
    }

    async fn wait_for_owner_globals(
        &self, through: Version, patience: std::time::Duration, missed: impl FnOnce(ShardId) -> Anomaly + Send,
    ) -> Result<()> {
        let mut changed = self.applied.subscribe();
        let wait = async {
            loop {
                if self.unacknowledged(through).is_empty() {
                    return Ok(());
                }
                if changed.changed().await.is_err() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                        "Home stopped while a global record waited for the shards"));
                }
            }
        };
        match tokio::time::timeout(patience, wait).await {
            Ok(answer) => answer,
            Err(_) => {
                let silent = self.unacknowledged(through);
                if silent.is_empty() {
                    return Ok(());
                }
                Err(missed(silent[0]))
            }
        }
    }

    /// Raises the database-wide predecessor to `time`, a time a stream of the log took that home's own state did not
    /// see: every later grant's time lies above it (V1, SHARD-v1 §5). A shard opened from its root after home resumed
    /// reports its own last time here.
    pub fn raise_time(&self, time: Timestamp) {
        let mut state = self.lock();
        state.previous = Some(state.previous.map_or(time, |previous| previous.max(time)));
    }

    /// Raises the database-wide keeper-witnessed commit timestamp floor so every later grant is at or above `time`.
    pub fn raise_commit_ts(&self, time: Timestamp) {
        let mut state = self.lock();
        state.commit_ts = state.commit_ts.max(time);
    }

    /// Reads the database's durable census read fence from home's log.
    pub(crate) async fn census_fence(&self) -> Result<Option<Timestamp>> {
        self.log.census_fence().await
    }

    /// The versions of the visible-class global records home began and has not committed, among them those whose append's
    /// outcome was lost: what a home that replaces this one resumes with ([`HomeResume::gating_over`]).
    pub fn uncommitted_globals(&self) -> BTreeSet<Version> { self.lock().armed.visible_versions() }

    /// The placement map as of home's committed global records.
    pub fn placement(&self) -> ShardPlacement { self.lock().meta.shard_placement().clone() }

    /// The shard that owns the anchor `place`'s first cell, and its epoch: the edge routes by it (SHARD-v1 §3 step 1,
    /// SHARD-v2 R57 §3). The anchor names the coordinator only; a request's rows lie at cells of their own.
    pub fn route(&self, place: Place) -> PlaceOwner { self.lock().meta.shard_placement().owner(place.anchor_cell()) }

    /// The last version appended for `shard`'s stream.
    pub fn stream_head(&self, shard: ShardId) -> Option<Version> { self.lock().streams.get(&shard).copied() }

    /// Takes the next version for a global record of home's own stream, and gates every other shard's grants on it
    /// until it commits.
    pub fn begin_global(self: &Arc<Self>, record: Record) -> Result<PendingGlobal> {
        self.begin_record(record, rtdb_history::Entry::default(), true, true)
    }

    /// Takes the next version for the `Prepare` of a new incarnation of `shard`'s database, which names the database by that
    /// version ([`crate::multi::remote::topology::database_of`], SHARD-v2 §2): the id is unique per `Prepare` and is durable with it.
    pub fn begin_prepare(self: &Arc<Self>, shard: ShardId, home_database: uuid::Uuid, capacity: u32) -> Result<(PendingGlobal, uuid::Uuid)> {
        let mut pending = self.begin_global(Record::Shard(ShardRecord::Prepare { shard, database: uuid::Uuid::nil(), capacity }))?;
        let database = crate::multi::remote::topology::database_of(home_database, shard, pending.version);
        pending.record = Some(Record::Shard(ShardRecord::Prepare { shard, database, capacity }));
        Ok((pending, database))
    }

    pub(crate) async fn cover_first_split(
        self: &Arc<Self>, places: Vec<PlaceRange>, cancelled: &tokio_util::sync::CancellationToken,
    ) -> Result<()> {
        if places.is_empty() {
            return Ok(());
        }
        let record = Record::Shard(ShardRecord::ScanCovered { places });
        let mut committed = self.globals_committed.subscribe();
        loop {
            if cancelled.is_cancelled() {
                return Err(Anomaly::from_code(crate::errors::FIRST_SPLIT_UNSCANNED, "The first-split scan was cancelled before it recorded coverage"));
            }
            match self.begin_record(record.clone(), rtdb_history::Entry::default(), false, false) {
                Ok(pending) => return pending.commit().await.map(drop),
                Err(error) if is_home_slot_held(&error) => {
                    // A plain home write may settle without shipping a global, so a quiet stream must also wake this retry.
                    tokio::select! {
                        _ = cancelled.cancelled() => {},
                        _ = committed.changed() => {},
                        () = tokio::time::sleep(std::time::Duration::from_millis(100)) => {},
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Takes the next version for a Pass B section entry on home's own stream, and gates every other shard's grants on
    /// it until it commits.
    pub async fn begin_global_sections(self: &Arc<Self>, sections: rtdb_history::Entry) -> Result<PendingGlobal> {
        self.await_window(&sections).await?;
        self.begin_record(Record::Beacon, sections, true, true)
    }

    /// [`Self::begin_global_sections`], waiting while home is a participant of an open cross-shard transaction when
    /// `sections` carry a `Restored` (SHARD-v2 §1 A20: no version above an open transaction until its copy lands).
    pub async fn begin_global_after_slot(self: &Arc<Self>, sections: rtdb_history::Entry) -> Result<PendingGlobal> {
        self.await_window(&sections).await?;
        self.begin_waiting(Record::Beacon, sections, true, true).await
    }

    /// Waits until a global record of `sections` may be granted (SHARD-v2 §5): one of the visible class opens a gate
    /// window only once the gap after the last has passed, unless no shard other than home holds a grant it would hold
    /// back. One that gates nobody never waits.
    async fn await_window(&self, sections: &rtdb_history::Entry) -> Result<()> {
        let visible = rtdb_tx::log_entry::gates_shard_grants(&probe(&Record::Beacon, sections)?, &rtdb_shard_proof::PlacedRecordFacts).unwrap_or(true);
        if !visible {
            return Ok(());
        }
        let mut committed = self.globals_committed.subscribe();
        loop {
            if self.lock().window_may_open() {
                return Ok(());
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a global record waited for a gate window"));
            }
        }
    }

    /// Takes the next version for `record` / `sections` as [`Self::begin_record`] does, waiting for the ending of an
    /// open transaction that holds a participant where the record is refused for it: its copy's landing wakes the wait. A `Place`
    /// whose receiver's issued bound is being raised (SHARD-v2 R60 §1 F1) waits for that Mark's landing likewise.
    async fn begin_waiting(self: &Arc<Self>, record: Record, sections: rtdb_history::Entry, gate: bool, after_slot: bool) -> Result<PendingGlobal> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            match self.begin_record(record.clone(), sections.clone(), gate, after_slot) {
                Err(error) if is_home_slot_held(&error) || own::is_lease_due(&error) => {
                    if committed.changed().await.is_err() {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a restore or placement waited on a slot"));
                    }
                }
                begun => return begun,
            }
        }
    }

    /// Takes the next version for `record` / `sections`, a frame of home's own stream; a global record of the visible
    /// class (`gate`) gates every other shard's grants until it commits, and any other, such as a `Mark`, gates
    /// none.
    ///
    /// A `Restored` section or a `Place` changes what a transaction's copy at `v` would fold its effects against, so
    /// with `after_slot` it lands only once no open transaction holds a participant it involves (`XactLedger::holds`):
    /// it is refused [`HOME_SLOT_HELD`] until then (A20). Census sections, markers and a `RootPublish` change no fold
    /// state and take their version at once.
    fn begin_record(
        self: &Arc<Self>, record: Record, sections: rtdb_history::Entry, gate: bool, after_slot: bool,
    ) -> Result<PendingGlobal> {
        debug_assert!(sections.is_empty() || record == Record::Beacon, "a frame carries a record or sections, never both");
        if matches!(&record, Record::Shard(record) if record.is_control_entry()) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A Home Control record requires the Control slot"));
        }
        let mut state = self.lock();
        if let Record::Shard(ShardRecord::Place { shard, .. }) = &record
            && state.loss_epochs.contains_key(shard) && !state.loss_refuted_fences.contains(shard)
        {
            return Err(Anomaly::from_code(crate::errors::RESTORING, "Owner placement waits for its loss roster"));
        }
        if matches!(&record, Record::Shard(ShardRecord::ScanCovered { .. }))
            && (state.xacts.holds(ShardId::HOME) || state.outstanding.get(&ShardId::HOME).is_some_and(|versions| !versions.is_empty()))
        {
            return Err(home_slot_held());
        }
        if after_slot && restored_cap(&sections)?.is_some() && state.xacts.holds(ShardId::HOME) {
            return Err(home_slot_held());
        }
        if matches!(&record, Record::Shard(ShardRecord::Adopted { .. })) && state.xacts.holds(ShardId::HOME) {
            return Err(home_slot_held());
        }
        let reach = gate.then(|| reach_of(state.meta.shard_placement(), &record, &sections)).flatten();
        if drains::is_topology_record(&record) && reach.is_some() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Place and Stream take a version through the placement drain"));
        }
        if reach.is_some() {
            state.check_reachable(&record)?;
        }
        self.take_global(&mut state, record, sections, reach)
    }

    fn take_global(
        self: &Arc<Self>, state: &mut HomeState, record: Record, sections: rtdb_history::Entry, reach: Option<Reach>,
    ) -> Result<PendingGlobal> {
        let epoch = state.sequencer.home_epoch();
        let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
        let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
        // SHARD-v2 R60 §1 F1: a `Place` is a version at which its receiver receives a record.
        let receiver: Vec<ShardId> = match &record {
            Record::Shard(ShardRecord::Place { shard, .. }) => vec![*shard],
            _ => Vec::new(),
        };
        let version = self.take(state, seat, GlobalGate::Owner, &ask, false, &receiver)?[0].version;
        let gate = reach.is_some();
        if let Some(reach) = reach {
            state.armed.insert(version, reach);
        }
        state.begun.insert(version);
        Ok(PendingGlobal { home: Arc::clone(self), version, record: Some(record), sections, gate })
    }

    /// Gives `places` to `shard` under `epoch` with a global `Place` record (SHARD-v1 §9 step 3). The first `Place` of a
    /// database, the one that first runs a shard, is preceded by the admission of the lazy schema families
    /// ([`Self::admit_shard_schemas`]), so a database that never places keeps its bytes.
    ///
    /// A `Place` waits while a participant it involves has an open cross-shard transaction, until its copy lands: the
    /// copy at `v` folds effects decided against the placement the transaction began under (A20).
    pub async fn place(self: &Arc<Self>, places: Vec<PlaceRange>, shard: ShardId, epoch: u64) -> Result<Bound> {
        self.place_record(places, shard, epoch, None, true).await
    }

    /// [`Self::place`] for a shard whose writer runs on another node: the same `Place` record names `seat`, the node that
    /// holds the shard's writer, so the placement map and the seat change atomically, in one frame (SHARD-v2 R4).
    pub async fn place_seated(self: &Arc<Self>, places: Vec<PlaceRange>, shard: ShardId, epoch: u64, seat: String) -> Result<Bound> {
        self.place_record(places, shard, epoch, Some(seat), true).await
    }

    pub(super) async fn require_placed_reaction_layouts(&self) -> Result<()> {
        for entry in self.log.reaction_enrollments().await? {
            entry.interest.require_placed_admission()?;
        }
        Ok(())
    }

    async fn place_record(
        self: &Arc<Self>, places: Vec<PlaceRange>, shard: ShardId, epoch: u64, seat: Option<String>, after_slot: bool,
    ) -> Result<Bound> {
        self.require_placed_reaction_layouts().await?;
        self.admit_shard_schemas().await?;
        let record = Record::Shard(ShardRecord::Place { places, shard, epoch, seat });
        let pending = if after_slot {
            self.begin_placement(record).await?
        } else {
            // A V9 fence moves no ranges and decides the open transactions itself.
            self.begin_waiting(record, rtdb_history::Entry::default(), true, false).await?
        };
        pending.commit().await
    }

    /// Appends the `SchemaAdmitted` of the lazy families this build writes (the placement map's, `rtdb.fold.PlacedHeadSnapshot`)
    /// the first time the database runs a shard, before any Mark can be written, and never again: home's metadata holds
    /// the admission from its landing on, and from a resume's frames. A database of one stream never places, so never
    /// admits it.
    pub(crate) async fn admit_shard_schemas(self: &Arc<Self>) -> Result<()> {
        let admission = {
            let state = self.lock();
            let heads: &dyn rtdb_fold_persisted::HeadExtension = &crate::PlacedHead;
            state.meta.admitted_schemas().lazy_admissions(&heads.inventory()?)?
        };
        let Some(admission) = admission else { return Ok(()) };
        let sections = rtdb_history::Entry::new(vec![rtdb_value::schema::Framed::encode(&admission)?.into_untyped()])?;
        self.begin_record(Record::Beacon, sections, false, false)?.commit().await.map(drop)
    }

    /// Fences `shard` after its writer died (SHARD-v1 §9, stage 1): a unilateral `Place` of every place it owns to the
    /// same shard under `epoch + 1`. From its commit home refuses the old epoch's frames, and the old epoch's unwritten
    /// versions are holes. Returns the new epoch.
    ///
    /// A shard whose writer runs on another node names the successor's node as `seat`: the same `Place` that bumps the
    /// epoch records it (SHARD-v2 R4). A shard in home's process has none.
    pub(in crate::multi) async fn fence(self: &Arc<Self>, shard: ShardId, epoch: u64, seat: Option<String>) -> Result<u64> {
        self.fence_owner(shard, epoch, seat, None).await
    }

    pub(in crate::multi) async fn fence_loss_survivor(
        self: &Arc<Self>, shard: ShardId, epoch: u64, seat: Option<String>, batch: uuid::Uuid,
    ) -> Result<u64> {
        self.fence_owner(shard, epoch, seat, Some(batch)).await
    }

    async fn fence_owner(self: &Arc<Self>, shard: ShardId, epoch: u64, seat: Option<String>, batch: Option<uuid::Uuid>) -> Result<u64> {
        let places = {
            let state = self.lock();
            let placement = state.meta.shard_placement();
            if state.loss_epochs.get(&shard).filter(|(at, _)| *at == epoch).map(|(_, batch)| *batch) != batch {
                return Err(Anomaly::from_code(crate::errors::RESTORING,
                    "An open loss roster owns this epoch's fence"));
            }
            if placement.epoch(shard) != Some(epoch) || !placement.has_fence_intent(shard, epoch) {
                return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                    "The placement fence requires a durable intent for the current owner epoch"));
            }
            placement.ranges_of(shard)
        };
        let next = epoch.checked_add(1).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard's epoch is exhausted"))?;
        let places = places.iter().map(place_range).collect();
        if batch.is_some() {
            self.install_end(shard, next).await?;
            self.lock().loss_refuted_fences.insert(shard);
        }
        // Not held behind a slot: a slot its dead coordinator never settled is voided by this very fence
        // ([`Self::install_end`]), and the fence moves no place, only the epoch.
        let fenced = self.place_record(places, shard, next, seat, false).await?;
        // Every version granted to the old epoch is below the fence, since the gate held the shard's grants while the
        // `Place` was in flight: each is a hole now, which completeness no longer waits for (V5).
        if let Some(outstanding) = self.lock().outstanding.get_mut(&shard) {
            outstanding.retain(|version| *version > fenced.through);
        }
        if batch.is_none() {
            self.install_end(shard, next).await?;
        }
        // R60 M2: a successor seat answers for the shard again.
        self.lock().unreachable.remove(&shard);
        Ok(next)
    }

    /// Fences an owner hosted on Home, where Home already has exclusive append authority.
    pub(in crate::multi) async fn fence_home_log_owner(self: &Arc<Self>, shard: ShardId, epoch: u64) -> Result<u64> {
        self.bar_home_log_owner_epoch(shard, epoch).await?;
        self.fence(shard, epoch, None).await
    }

    /// Seats `shard`'s writer on `node` when no `Place` seated it (a legacy placement, SHARD-v2 R4): a `Place` of the places
    /// it owns to itself under its own epoch, which moves nothing and records the seat. Done once: a shard that has a seat
    /// keeps it, and the call answers without a record. Held behind a slot like any Place that is not a fence (a wake holds none).
    pub async fn seat_unseated(self: &Arc<Self>, shard: ShardId, node: &str) -> Result<()> {
        let (places, epoch) = {
            let state = self.lock();
            let placement = state.meta.shard_placement();
            if placement.seat_of(shard).is_some() {
                return Ok(());
            }
            let epoch = placement.epoch(shard).filter(|_| shard != ShardId::HOME)
                .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_INVALID, "Only a placed shard other than home is seated"))?;
            (placement.ranges_of(shard), epoch)
        };
        let places = places.iter().map(place_range).collect();
        self.place_record(places, shard, epoch, Some(node.to_owned()), true).await.map(drop)
    }

    /// The installed end of `coordinator`'s epochs below `epoch` (SHARD-v2 §4 X6, X7), once home's `Place` that bumped
    /// them is in the log: no `Xact` of theirs lands after it, so an `Xact` the log holds before it decides its
    /// transaction, read back from the log where an append's outcome was lost, and every other transaction they
    /// coordinate is voided. Each participant's copy is then owed.
    async fn install_end(self: &Arc<Self>, coordinator: ShardId, epoch: u64) -> Result<()> {
        let undecided = self.lock().xacts.undecided_of(coordinator);
        if let Some(first) = undecided {
            // X6, X7: absence is evidence only after reading the coordinator's own stream.
            let log = {
                let state = self.lock();
                let placement = state.meta.shard_placement();
                if coordinator == ShardId::HOME
                    || (placement.stream_of(coordinator).is_none() && !placement.ranges_of(coordinator).is_empty())
                {
                    Arc::clone(&self.log)
                } else {
                    state.own.readers.get(&coordinator).cloned().ok_or_else(|| Anomaly::from_code(
                        rtdb_log::errors::LOG_UNAVAILABLE, "The coordinator's stream has no registered reader",
                    ))?
                }
            };
            let frames = log.stream_end(coordinator, Version(first.0.saturating_sub(1))).await?;
            let mut state = self.lock();
            for frame in frames.iter().filter(|frame| matches!(frame.record, Record::Shard(ShardRecord::Xact { .. }))) {
                state.land_xact(coordinator, &frame.record);
            }
        }
        let lead = {
            let mut state = self.lock();
            for v in state.xacts.installed(coordinator, epoch) {
                state.release_span(v);
            }
            self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if lead {
            self.lead().await;
        }
        Ok(())
    }

    /// Reconciles home's own lost gating frames against the final log prefix (V6). A frame home appended on a holder's
    /// behalf is not among them (R87 X.37.3): the appender settles it by its own SL′ recovery before it appends again
    /// ([`Home::settle_unknown`]), so a lead is all this asks for while one is unknown. A resumed home already reads from the
    /// successor's installed end.
    pub(crate) async fn recover_lost(self: Arc<Self>) {
        let (nothing_lost, unknown) = {
            let state = self.lock();
            (state.lost_globals.is_empty(), !state.unknown_behalf.is_empty())
        };
        if nothing_lost && !unknown {
            return;
        }
        use super::lost_xact::{Pending, SettledLog, reconcile};

        if !nothing_lost {
            let settled = match SettledLog::read(self.log.as_ref()).await {
                Ok(settled) => Some(settled),
                Err(error) => {
                    tracing::warn!(%error, "Home could not read its settled end");
                    None
                }
            };
            if let Some(settled) = settled {
                let lost_globals: Vec<_> = self.lock().lost_globals.iter().map(|(version, lost)| (*version, lost.after)).collect();
                for (version, after) in lost_globals {
                    let outcome = reconcile(&settled, Pending { version, after }).await;
                    self.lock().apply_reconciliation(outcome);
                }
            }
        }
        let lead = {
            let mut state = self.lock();
            (self.queue_due(&mut state) || state.control_ready() || !state.unknown_behalf.is_empty())
                && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if lead {
            self.lead().await;
        }
    }

    /// R87 X.37.3, SL′: the appending seat settles the frames it appended on holders' behalf whose append's outcome is unknown,
    /// before it appends anything more: `recover_append` fences the stand that appended them and answers the installed end, and
    /// each frame landed exactly when its log position lies at or below it ([`HomeState::settle_unknown_behalf`]). Nothing
    /// above that end is appended meanwhile, so the answer is the frames' own. Returns `false`, keeping every slot outstanding
    /// and every holder held, while the recovery does not answer: the next lead tries again, and a successor home relearns
    /// the slots from its data stream (X.37.2). Home never reads a holder's stream back on its behalf.
    pub(super) async fn settle_unknown(&self) -> bool {
        let first = {
            let state = self.lock();
            state.unknown_behalf.iter().flat_map(|unknown| unknown.lsns.iter().copied()).min()
        };
        let Some(first) = first else { return true };
        let end = match self.log.recover_append(first).await {
            Ok(Some(recovered)) => recovered.end,
            Ok(None) => {
                tracing::warn!(first = first.0, "Home's log cannot settle an unknown append it made on a holder's behalf");
                return false;
            }
            Err(error) => {
                tracing::warn!(%error, first = first.0, "Home could not settle an unknown append it made on a holder's behalf");
                return false;
            }
        };
        let pushed = {
            let mut state = self.lock();
            // What landed may be what an owed frame waited on, and what did not is owed again: the leader drains both.
            let pushed = state.settle_unknown_behalf(end);
            self.queue_due(&mut state);
            pushed
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if pushed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        true
    }

    /// The restorable floor in force on home's own database, which the root home publishes records
    /// (`RootPublish::writer_history_floor`).
    pub async fn restorable_version(&self) -> Result<Version> { self.log.restorable_version().await }

    /// The newest keeper-witnessed lower bound a frame of home's log carries ([`OwnerPort::carried_witness`]).
    pub(crate) fn carried_witness(&self) -> Option<Timestamp> { self.log.carried_witness() }

    /// The newest lower bound the next frame home appends carries. Read inside [`Self::append_exclusive`]'s build, with the
    /// log to the group, it is what the group's first frame carries.
    pub(crate) fn pending_witness(&self) -> Option<Timestamp> { self.log.pending_witness() }

    #[cfg(test)]
    pub(crate) fn oldest_pending_copy(&self, shard: ShardId) -> Option<Version> { self.lock().xacts.open_floor(shard) }

    /// The cut of the one version line this home certifies under its current tenure (SHARD-v2 R49): the newest version it has granted,
    /// read **first**, then covered by a durable Mark. Every decision acknowledged before the call was granted a version at or below
    /// the one read, whichever owner decided it, so a read at the answered cut sees every prior acknowledged decision across the owners.
    /// The Mark is an append to home's log: a home whose tenure ended cannot append it, so a deposed home never certifies a cut. A
    /// caller arriving while a Mark is in flight shares it when its `w` reaches that caller's version and otherwise waits for the next
    /// ([`Home::mark_through`] coalesces), so one round serves every caller of a batch.
    pub async fn certified_cut(self: &Arc<Self>) -> Result<Version> {
        let granted = self.lock().sequencer.last();
        self.mark_reaching(granted).await?;
        Ok(granted)
    }

    /// The system time of the version line at `cut` (SHARD-v2 ix-interface 2, R36): the time home granted the last timed version at
    /// or below it, the one time every pinned read at `cut` takes whatever owners it touches. `None` where home's ledger does not
    /// reach back to `cut` (a cut below the oldest grant it keeps, or home resumed after it).
    pub fn cut_time(&self, cut: Version) -> Option<Timestamp> { self.lock().times.at(cut) }

    /// Empties the ledger, as a home that resumed holds it (`resuming` starts it empty): every cut is then answered from durable state.
    #[cfg(test)]
    pub(crate) fn forget_times(&self) { self.lock().times = times::VersionTimes::default(); }

    /// The lowest version a live read lease holds on `shard` (SHARD-v2 ix-interface 2, A21): a pinned cut whose reader cannot pin
    /// the shard in memory holds its retention here. A trim past the lease's cut waits, and a
    /// history floor raise is clamped to it ([`Home::read_floors`]). A lease that lapsed holds nothing. `None` where none is live.
    ///
    /// A live change-feed cursor hold clamps every shard too ([`Home::hold_cursor`], SHARD-v2 R62): the lower of the two.
    pub fn read_floor(&self, shard: ShardId) -> Option<Version> {
        let lo = self.log.witnessed_lower();
        let state = self.lock();
        [state.read_leases.floor(shard, std::time::Instant::now()), state.cursors.floor(lo)].into_iter().flatten().min()
    }

    /// Binds the physical checkpoint source before Home serves the owner streams.
    pub(crate) fn attach_trim_storage(&self, databases: Arc<dyn ShardDatabases>) {
        self.trim_storage.get_or_init(|| databases);
    }

    /// An owner authorised by a previous tenure could still finish a trim through a durably listed root.
    /// Seed that upper bound before serving leases; new trims are ordered by explicit intents.
    pub(super) fn recover_trim_intents(&self, roots: &[crate::ShardRoot]) {
        let mut state = self.lock();
        for root in roots {
            if state.meta.shard_placement().stream_of(root.shard).is_some_and(|stream| root.frontier.0 > stream.since) {
                state.read_leases.remember_trim(root.shard, root.frontier);
            }
        }
    }

    /// Registers the frontier before an owner can drop any of its stream.
    pub fn begin_trim(&self, shard: ShardId, epoch: u64, frontier: Version) -> Result<()> {
        let lo = self.log.witnessed_lower();
        let mut state = self.lock();
        let placement = state.meta.shard_placement();
        if placement.epoch(shard) != Some(epoch) || placement.stream_of(shard).is_none() {
            return Err(stale("Home no longer recognises the owner of the stream being trimmed"));
        }
        if state.own.listed.get(&shard).is_none_or(|(listed, _)| *listed < frontier) {
            return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED, "The shard's trim frontier is not listed at Home"));
        }
        if state.cursors.floor(lo).is_some_and(|cut| cut < frontier) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A live cursor holds the shard below this trim"));
        }
        state.read_leases.begin_trim(shard, frontier, std::time::Instant::now())
    }

    /// The lease clock is injected so a test can let a lease lapse without waiting out its TTL.
    pub(crate) async fn take_read_lease_at(
        &self, shards: BTreeSet<ShardId>, at: Version, now: impl FnOnce() -> std::time::Instant + Send,
    ) -> Result<ReadLeaseGrant> {
        loop {
            let databases = {
                let mut state = self.lock();
                let raised_floor = state.meta.raised_floor();
                if !shards.is_empty() {
                    crate::retired_below(raised_floor, at)?;
                }
                let mut retained_floor = Version(0);
                let mut missing = Vec::new();
                for stream in shards.iter().filter_map(|&shard| state.meta.shard_placement().stream_of(shard)) {
                    let database = stream.database();
                    match state.retained_owner_floors.get(&database) {
                        Some(&floor) => retained_floor = retained_floor.max(floor),
                        None => missing.push(database),
                    }
                }
                if missing.is_empty() {
                    return state.read_leases.take(shards, at, raised_floor, retained_floor, now());
                }
                missing
            };
            let storage = self.trim_storage.get().ok_or_else(|| Anomaly::from_code(
                rtdb_writer::errors::INCOMPLETE, "Home has no checkpoint source for a selected owner",
            ))?;
            let floors = futures::future::try_join_all(databases.into_iter().map(|database| async move {
                Ok::<_, Anomaly>((database, storage.retained_floor(database).await?))
            })).await?;
            let mut state = self.lock();
            for (database, floor) in floors {
                let held = state.retained_owner_floors.entry(database).or_insert(floor);
                *held = (*held).max(floor);
            }
        }
    }

    /// The lowest version a live read lease holds on each shard that has one ([`Home::read_floor`]).
    /// A live cursor hold ([`Home::hold_cursor`]) is a floor on every shard the placement names, home included, whatever leases say.
    pub fn read_floors(&self) -> BTreeMap<ShardId, Version> {
        let lo = self.log.witnessed_lower();
        let state = self.lock();
        let mut floors = state.read_leases.floors(std::time::Instant::now());
        if let Some(cursor) = state.cursors.floor(lo) {
            for shard in state.meta.shard_placement().shards().chain(std::iter::once(ShardId::HOME)) {
                let held = floors.entry(shard).or_insert(cursor);
                *held = (*held).min(cursor);
            }
        }
        floors
    }

    /// Holds a change-feed cursor's retention on every shard (SHARD-v2 R62) from `after`, under the writer's enrollment record at
    /// `enrollment`, until `window` ends: the writer's ordered pin record admitted the enrollment, and this is what makes every
    /// owner keep the history it names ([`Home::read_floors`]), the owners the cursor's position has had and will have alike.
    /// A repeat of the enrollment changes nothing.
    pub fn hold_cursor(&self, name: &str, enrollment: Version, after: Version, window: rtdb_history::history_pin::CursorPinWindow) -> Result<()> {
        let lo = self.log.witnessed_lower();
        self.lock().cursors.hold(name, enrollment, after, window, lo)
    }

    /// Moves the cursor hold of `name` up to `after`, which the writer acknowledged in order, never down, and answers the cut it holds
    /// ([`CursorHolds::advance`](cursor_holds::CursorHolds)). Refused [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED) once the hold's
    /// fixed deadline passed on the keepers' clock.
    pub fn advance_cursor(&self, name: &str, enrollment: Version, after: Version) -> Result<Version> {
        let lo = self.log.witnessed_lower();
        self.lock().cursors.advance(name, enrollment, after, lo)
    }

    /// Ends the cursor hold of `name`.
    pub fn release_cursor(&self, name: &str) { self.lock().cursors.release(name); }

    /// Where the cursor hold of `name` stands on the keepers' clock: the typed pre-lapse signal ([`Standing::Warn`]) and its deadline,
    /// answered with no feed event, so an idle consumer is warned too.
    pub fn cursor_standing(&self, name: &str) -> Standing {
        let lo = self.log.witnessed_lower();
        self.lock().cursors.standing(name, lo)
    }

    /// The lowest cut a live cursor hold keeps on every shard, `None` while none is live: the bound the evidence of what each shard
    /// collected never claims past ([`Sharded::collection_evidence`](crate::Sharded::collection_evidence)).
    pub fn cursor_floor(&self) -> Option<Version> {
        let lo = self.log.witnessed_lower();
        self.lock().cursors.floor(lo)
    }

    /// Whether `shard` is complete through `v` (V5): no version at or below `v` it was granted is still unwritten and
    /// unreleased, so every frame it will write at or below `v` is in home's log.
    pub fn complete_through(&self, shard: ShardId, v: Version) -> bool { Self::complete_in(&self.lock(), shard, v) }

    /// [`Self::complete_through`] under home's lock.
    fn complete_in(state: &HomeState, shard: ShardId, v: Version) -> bool {
        !state.outstanding.get(&shard).is_some_and(|outstanding| outstanding.range(..=v).next().is_some())
            && !state.xacts.open_through(shard, v)
            && !Self::below_lost_lease(state, shard, v)
            && !state.own.lost_through(shard, v)
    }

    /// V7: whether home took over from a home whose lease may have granted `shard`, a shard writing its own log, a
    /// version at or below `v` its stream does not show yet: until the shard's beacon, or any frame above the old
    /// lease, lands, home cannot tell a hole from a frame still to land.
    fn below_lost_lease(state: &HomeState, shard: ShardId, v: Version) -> bool {
        state.own.unknown_through.get(&shard).is_some_and(|floor| {
            let needed = v.min(*floor);
            needed > state.streams.get(&shard).copied().unwrap_or(Version(0))
        })
    }

    /// What a shard writer watches to fold the frames home appended on its stream on its behalf while it is idle
    /// (SHARD-v1 §6.8).
    pub(crate) fn pushed(&self) -> watch::Receiver<u64> { self.pushed.subscribe() }

    /// The copies home owes participants of the cross-shard transactions in flight (SHARD-v2 §4 X4), each queued once
    /// it is due: its stream has nothing outstanding, its lower transactions have been copied on it, and, for a shard
    /// other than home, no global record of the visible class is uncommitted (V6), at a fresh version that takes no
    /// time. Returns whether one was queued; a caller outside the leader then leads.
    fn queue_due(&self, state: &mut HomeState) -> bool {
        let mut queued = false;
        let mut mailed = false;
        // R87 X.19, X1-D: a reserved holder's `Held` goes at its hold slot first; its landing is the acknowledgement.
        for owed in state.xacts.take_held_due() {
            match self.held_batch(state, owed) {
                Ok(HeldDue::Batch(batch)) if batch.shard != ShardId::HOME => {
                    state.own.mail.entry(batch.shard).or_default().push(batch);
                    mailed = true;
                }
                Ok(HeldDue::Batch(batch)) => {
                    let (reply, _) = oneshot::channel();
                    state.queue.push(Queued { batch, reply, on_behalf: true, fence_read: None });
                    queued = true;
                }
                Ok(HeldDue::Wait) => state.xacts.owe_held(owed),
                Ok(HeldDue::Released) => {}
                Err(error) => {
                    tracing::error!(%error, shard = owed.shard.0, "Home could not build a Held it owes a reserved holder");
                    state.xacts.owe_held(owed);
                }
            }
        }
        for behalf in state.xacts.take_waiting() {
            match self.behalf_batch(state, behalf) {
                // A participant other than home writes its own log, which only its writer appends; its port delivers it.
                Ok(Some(batch)) if batch.shard != ShardId::HOME => {
                    state.own.mail.entry(batch.shard).or_default().push(batch);
                    mailed = true;
                }
                Ok(Some(batch)) => {
                    let (reply, _) = oneshot::channel();
                    state.queue.push(Queued { batch, reply, on_behalf: true, fence_read: None });
                    queued = true;
                }
                Ok(None) => state.xacts.owe(behalf),
                // V7: the participant's copy waits for the lease, whose landing owes it again.
                Err(error) if own::is_lease_due(&error) => state.xacts.owe(behalf),
                Err(error) => {
                    tracing::error!(%error, shard = behalf.shard.0, "Home could not build a frame it owes a cross-shard participant");
                    state.xacts.owe(behalf);
                }
            }
        }
        if mailed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        queued
    }

    /// The current seat epoch of `shard`, home's own for home; `None` for a shard no longer placed.
    fn seat_epoch(state: &HomeState, shard: ShardId) -> Option<u64> {
        if shard == ShardId::HOME {
            Some(state.sequencer.home_epoch().0)
        } else {
            state.meta.shard_placement().epoch(shard)
        }
    }

    /// R87 X.19, X1-D: the `Held` `owed` names, at its reserved hold slot and sealed at that slot's time, once every lower
    /// version granted to its holder has landed or was released (V1). A fence that bumped the holder's epoch released the
    /// slot, and its successor never writes an old epoch's `Held`.
    fn held_batch(&self, state: &HomeState, owed: Owed) -> Result<HeldDue> {
        let home_epoch = state.sequencer.home_epoch();
        let Some(epoch) = Self::seat_epoch(state, owed.shard) else { return Ok(HeldDue::Released) };
        let Some((at, time, record)) = state.xacts.held_frame(owed, epoch) else { return Ok(HeldDue::Released) };
        if state.outstanding.get(&owed.shard).and_then(|outstanding| outstanding.first()) != Some(&at) {
            return Ok(HeldDue::Wait);
        }
        Ok(HeldDue::Batch(FrameBatch {
            terms: Default::default(), shard: owed.shard, epoch, home_epoch,
            frames: vec![ShardFrame::record(at, record).with_time(Some(time))], released: Vec::new(),
        }))
    }

    /// The batch of `behalf` if it is due now, under its shard's current epoch.
    fn behalf_batch(&self, state: &mut HomeState, behalf: Owed) -> Result<Option<FrameBatch>> {
        let shard = behalf.shard;
        let home_epoch = state.sequencer.home_epoch();
        let epoch = if shard == ShardId::HOME {
            home_epoch.0
        } else {
            match state.meta.shard_placement().epoch(shard) {
                Some(epoch) => epoch,
                None => return Ok(None),
            }
        };
        // R87 X.19, X1-S: a reserved holder whose `Held` never landed, and whose slots a fence released, owes nothing for a
        // refused or voided transaction.
        if state.xacts.reserved(behalf.v, shard).is_some_and(|slots| slots.seat_epoch != epoch)
            && !state.xacts.is_held(behalf.v, shard) && state.xacts.discharge_unheld(behalf)
        {
            return Ok(None);
        }
        // R87 X.19, X4″, XT-TIME: a reserved holder's terminal goes at its terminal slot, sealed at the slot's time, once every
        // lower version granted to it has landed (V1-H), while its seat keeps the epoch the take reserved under (X.25.2).
        if let Some((at, time)) = state.xacts.terminal_slot(behalf, epoch) {
            if !state.xacts.may_end(shard, behalf.v)
                || state.outstanding.get(&shard).and_then(|outstanding| outstanding.first()) != Some(&at)
            {
                return Ok(None);
            }
            let record = state.xacts.record(behalf)?;
            return Ok(Some(FrameBatch {
                terms: Default::default(), shard, epoch, home_epoch,
                frames: vec![ShardFrame::record(at, record).with_time(Some(time))], released: Vec::new(),
            }));
        }
        // R87 X.37.3: the one terminal at a fresh version is X.4's, at the successor epoch's first granted version, of a holder
        // whose durable `Held` a fence since released. Until a resumed home's V9′ round folds, no holder's slots are known, so
        // nothing is owed yet; after it, every holder has its slots, holds a released `Held`, or owes nothing. A holder with
        // no slots under its live epoch is corrupt, never given a fresh version (the stage-1 copy is gone).
        if state.registry.holds() {
            return Ok(None);
        }
        if !state.xacts.is_held(behalf.v, shard) {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "A holder of an open Xact has no slots under its live epoch")
                .with_context("shard", shard.0.into()).with_context("version", behalf.v.0.into()));
        }
        let outstanding = state.outstanding.get(&shard);
        if outstanding.is_some_and(|outstanding| !outstanding.is_empty()) || !state.xacts.may_end(shard, behalf.v)
            || state.armed.gates(shard)
        {
            return Ok(None);
        }
        let seat = Seat { shard, epoch };
        let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
        let version = self.take(state, seat, GlobalGate::Owner, &ask, false, &[])?[0].version;
        let record = state.xacts.record(behalf)?;
        Ok(Some(FrameBatch {
            terms: Default::default(), shard, epoch, home_epoch, frames: vec![ShardFrame::record(version, record)], released: Vec::new(),
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HomeState> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

}

/// What home can do with a reserved holder's owed `Held` now (R87 X.19).
enum HeldDue {
    /// The `Held` at its hold slot, due now.
    Batch(FrameBatch),
    /// A lower version granted to the holder has not landed yet.
    Wait,
    /// The `Held` is durable, the transaction closed, or a fence released the slot: nothing is owed.
    Released,
}

/// The most frames one group appends, as today's group commit holds at most `CAPACITY` transactions.
pub(crate) const GROUP_FRAMES: usize = 64;

/// The next group of `queue`, in arrival order: batches up to [`GROUP_FRAMES`] frames, the first always. A typed
/// submit's Exact seal is the seal of the group holding its frame, as at the main writer. Every
/// stream has at most one submission in flight, so splitting the queue reorders no stream (V1).
fn take_group(queue: &mut Vec<Queued>) -> Vec<Queued> {
    let mut taken = 0;
    let mut frames = 0;
    for queued in queue.iter() {
        if taken > 0 && frames + queued.batch.frames.len() > GROUP_FRAMES {
            break;
        }
        taken += 1;
        frames += queued.batch.frames.len();
    }
    queue.drain(..taken).collect()
}

/// The checks that stay with the appender (SHARD-v1 §5): a batch whose decision is due before `admit_before` is refused
/// once the keepers' witnessed `lower` has reached it, appending nothing.
pub(crate) fn admit_terms(batch: &FrameBatch, lower: Timestamp) -> Result<()> {
    if !batch.frames.is_empty() && batch.terms.admit_before.is_some_and(|cutoff| lower >= cutoff) {
        return Err(crate::late());
    }
    Ok(())
}

/// The coordinates of `batch`'s frame at `version`, landing at `at`: home's stream, or the shard with its epochs, and
/// the version as a signed offset from `at`.
pub(crate) fn coordinates(batch: &FrameBatch, version: Version, at: Lsn) -> Result<FrameCoordinates> {
    let stream = match NonZeroU32::new(batch.shard.0) {
        None => FrameStream::Home,
        Some(shard) => FrameStream::Shard { shard, epoch: batch.epoch, home_epoch: batch.home_epoch.0 },
    };
    frame_coordinates(stream, version, 0, at)
}

fn frame_coordinates(stream: FrameStream, version: Version, ordinal: u32, at: Lsn) -> Result<FrameCoordinates> {
    let offset = i64::try_from(i128::from(version.0) - i128::from(at.0)).map_err(|_| Anomaly::from_code(rtdb_history::errors::STREAM_MISALIGNED,
        format!("A frame at version {} lies too far from its log position {}", version.0, at.0)))?;
    Ok(FrameCoordinates { stream, offset, ordinal })
}

/// The frames of `shard`'s stream home appended on its behalf above `after` (SHARD-v2 §4 X4), its copies, which it folds
/// before it decides at a grant.
fn pushed_frames(state: &HomeState, shard: ShardId, after: Version) -> Vec<CommittedFrame> {
    state.forwarded.get(&shard).into_iter().flatten()
        .filter(|frame| frame.version > after
            && matches!(frame.record, Record::Shard(ShardRecord::Copy { .. })))
        .cloned().collect()
}

/// The record's form of a placement map range.
fn place_range(range: &PlacedRange) -> PlaceRange {
    match *range {
        PlacedRange::Home => PlaceRange::Home,
        PlacedRange::Prefixes { start, end } => PlaceRange::Prefixes { start: start.to_be_bytes(), end: end.map(u32::to_be_bytes) },
        PlacedRange::Cells { start, end } => PlaceRange::Cells { start: start.to_be_bytes(), end: end.map(u64::to_be_bytes) },
    }
}

impl Home {
    /// Decides the transactions a reseated home's log leaves undecided (SHARD-v2 §4 X6, X7): its Marks name them, and no
    /// record of its log decides them, so each is decided by what its coordinator's own stream holds through the
    /// coordinator's installed end: an `Xact` there commits (or refuses) it, none voids it. Never by a timeout, and never
    /// by home's own log alone: a coordinator other than home appends its `Xact` to its own database. A coordinator whose
    /// log home does not read yet is left undecided, which holds its participants; the next call tries again.
    pub async fn resolve_resumed(self: &Arc<Self>) -> Result<()> {
        let coordinators = self.lock().xacts.undecided_coordinators();
        for coordinator in coordinators {
            if coordinator != ShardId::HOME && !self.lock().own.readers.contains_key(&coordinator) {
                continue;
            }
            self.install_end(coordinator, u64::MAX).await?;
        }
        Ok(())
    }

    /// Returns unacknowledged holds whose required scope is already durable.
    fn deliverable_holds(state: &HomeState, shard: ShardId) -> Vec<Version> {
        let grants = state.meta.shard_placement().unit_scopes().grants();
        state.xacts.unacked(shard).into_iter().filter(|v| !state.xacts.is_scoped(*v) || grants.contains_key(&v.0)).collect()
    }

    /// Whether home owes `shard` a frame or hold its own port delivers (V7, X1, X4).
    fn owes_frames(state: &HomeState, shard: ShardId) -> bool {
        state.own.owes(shard) || !Self::deliverable_holds(state, shard).is_empty()
    }

    /// Delivers the holds `shard` owes an acknowledgement for, which its port does as it delivers what home owes it
    /// (X1): the acknowledgement lets its coordinator append the `Xact`. Returns whether one was new.
    pub(crate) fn ack_holds(&self, shard: ShardId) -> Result<bool> {
        let mut acked = false;
        let result: Result<()> = {
            let mut state = self.lock();
            Self::deliverable_holds(&state, shard).into_iter().try_for_each(|v| {
                acked |= state.xacts.ack(shard, v)?;
                Ok(())
            })
        };
        if acked {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        result.map(|()| acked)
    }

    /// Waits until every `Xact` below `version` is decided (SHARD-v2 §1, A20): a gating global's append lands only
    /// then, so a `Restored{cap}` cannot commit while an `Xact` below it is open on another coordinator.
    ///
    /// SHARD-v2 R60 M2: one that waits on an undecided `Xact` naming an owner past X8 is withdrawn, refused Busy
    /// [`OWNER_UNREACHABLE`](crate::errors::OWNER_UNREACHABLE) naming it: healthy shards stall only on what names that owner.
    async fn decided_below(&self, version: Version) -> Result<()> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            {
                let state = self.lock();
                if !state.xacts.undecided_below(version) {
                    return Ok(());
                }
                if let Some(shard) = state.xacts.undecided_naming(version, &state.unreachable) {
                    return Err(loss::unreachable(shard));
                }
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a global record waited on a cross-shard transaction"));
            }
        }
    }
}

#[async_trait::async_trait]
impl crate::OwnerPort for Home {
    fn hold_gate(&self) -> Option<Arc<rtdb_unit_store::crypt::lineage::hold_fence::HoldGate>> { self.log.hold_gate() }


    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        self.log.stage_erased_reactions(shard, erased).await
    }

    async fn stage_automatic_expiries(&self, edits: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>) -> Result<()> {
        self.log.stage_automatic_expiries(edits).await
    }

    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&rtdb_fold_persisted::row_deadlines::ExpiryDeadline>) -> Result<Vec<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>> {
        self.log.fired_automatic_expiries(through, limit, after).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { self.log.next_automatic_expiry().await }

    /// A fresh keeper round of home's own log (SHARD-v2 R69, §6).
    async fn keeper_lower(&self) -> Result<Timestamp> { Ok(self.log.commit_window(Timestamp::MAX).await?.0) }

    /// Reads the owner database's custody through home's own seat of the pool (SHARD-v2 R73).
    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        self.log.custody_firing(custodian, interest, place).await
    }

    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        self.grant_for(ask, false).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant through home's log answers every ask"))
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        self.submit_ordered(batch, None).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        let mut state = self.lock();
        // SHARD-v2 A13: a shard that asks for the globals above `globals_after` has folded every one through it: the
        // acknowledgement a history floor raise waits on. Keyed by its content and idempotent (home keeps the highest).
        // `u64::MAX` is a reader's "none", never an acknowledgement.
        if shard != ShardId::HOME && globals_after.0 != u64::MAX {
            let applied = state.globals_applied.entry(shard).or_insert(Version(0));
            if *applied < globals_after {
                *applied = globals_after;
                self.applied.send_modify(|count| *count = count.wrapping_add(1));
            }
        }
        let frames = state.forwarded.get(&shard).into_iter().flatten().filter(|frame| frame.version > after).cloned().collect();
        let ceiling = state.global_copy_ceiling(shard, after)?;
        let globals = state.globals.iter()
            .filter(|global| global.version > globals_after && ceiling.is_none_or(|v| global.version < v))
            .cloned().collect();
        Ok(Forwarded { frames, globals })
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        let state = self.lock();
        if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {
            return Err(stale("The read's shard epoch or home epoch is no longer current"));
        }
        Ok(StreamRound { head: state.streams.get(&shard).copied() })
    }

    async fn confirm_home_read(&self) -> Result<()> { self.log.confirm_home_read().await }

    fn witnessed_lower(&self) -> Timestamp { self.log.witnessed_lower() }

    fn carried_witness(&self) -> Option<Timestamp> { self.log.carried_witness() }


    async fn order_turn(&self, ask: crate::TurnAsk<'_>) -> Result<TurnOrder> {
        Home::order_turn(self, ask.database, ask.principal, ask.turn, ask.now, ask.changes, ask.delta)
    }

    async fn check_turn(&self, ask: crate::TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> {
        Home::check_turn(self, ask.database, ask.principal, ask.turn, ask.now)
    }

    async fn reserve(&self, ask: crate::ReserveAsk) -> Result<rtdb_typed::reservation::Grant> {
        let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a reservation asked it"))?;
        home.reserve(ask.conflict, ask.now, ask.deadline).await
    }

    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> {
        Home::finish_turn(self, ticket);
        Ok(())
    }

    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { Ok(Home::cut_time(self, cut)) }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        {
            let state = self.lock();
            if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {
                return Err(stale("The reopened stream's shard epoch or home epoch is no longer current"));
            }
        }
        let (epoch, landed) = if shard == ShardId::HOME {
            let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while its writer reopened"))?;
            let through = loop {
                let mut idle = std::pin::pin!(self.idle.notified());
                idle.as_mut().enable();
                {
                    let state = self.lock();
                    if !state.appending { break state.sequencer.last(); }
                }
                idle.await;
            };
            let recovered = self.log.settled_end().await?;
            let landed = self.log.stream_end_at(shard, after, recovered).await?;
            let unlanded: Vec<Version> = {
                let state = self.lock();
                state.outstanding.get(&ShardId::HOME).into_iter().flat_map(|outstanding| outstanding.range(..=through))
                    .filter(|&version| !owed.contains(version) && !state.begun.contains(version) && !state.lost_globals.contains_key(version))
                    .copied().collect()
            };
            home.release(ShardId::HOME, &unlanded);
            (epoch, landed)
        } else {
            let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a shard reopened"))?;
            let epoch = home.fence_home_log_owner(shard, epoch).await?;
            (epoch, self.log.stream_end(shard, after).await?)
        };
        let mut state = self.lock();
        // The stream's true last version: an append whose outcome was unknown moved it past its frames, landed or not.
        let last = landed.last().map_or(after, |frame| frame.version.max(after));
        if !landed.is_empty() || state.streams.contains_key(&shard) {
            let stream = state.streams.entry(shard).or_insert(last);
            *stream = (*stream).max(last);
        }
        let outstanding = state.outstanding.entry(shard).or_default();
        for version in owed.into_iter().filter(|version| *version > last) {
            outstanding.insert(version);
        }
        Ok(Reopened { epoch, landed })
    }
}

#[async_trait::async_trait]
impl ShardPort for Home {
    /// Carries the moved places' deadline slots into home's own database (SHARD-v2 R12): a merge into home.
    async fn adopt_slots(&self, moved: &crate::MovedPlaces, slots: crate::DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> {
        self.log.adopt_slots(moved, slots, lanes).await
    }

    /// Adds the moved rows' automatic expiries to home's own database's index (SHARD-v2 R69): a merge into home.
    async fn adopt_expiries(&self, moved: &crate::MovedPlaces, expiries: crate::HandedExpiries) -> Result<()> {
        self.log.adopt_expiries(moved, expiries).await
    }

    /// Joins a giver's reaction enrollments into home's own custody root (SHARD-v2 R73): a merge into home.
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>) -> Result<()> {
        self.log.adopt_reaction_enrollments(enrollments).await
    }

    async fn reaction_enrollments(&self) -> Result<Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>> { self.log.reaction_enrollments().await }

    async fn moved_reaction_lanes(&self, moved: &crate::MovedPlaces) -> Result<HandedReactionLanes> {
        self.log.moved_reaction_lanes(&|address| moved.touches_reaction(address)).await
    }

    async fn moved_slots(&self, moved: &crate::MovedPlaces) -> Result<crate::DeadlineSlots> { self.log.moved_slots(moved).await }

    /// Home's own custody root's basis for an exact restore (SHARD-v2 R73 at N > 1, R60 §4).
    async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        self.log.reaction_restore_basis(cut).await
    }

    async fn restore_row_deadlines(&self, restore: &crate::RowRestore<'_>) -> Result<()> {
        self.log.restore_row_deadlines(restore).await
    }

    /// Rewinds home's own custody root to its exact checkpoint at `cut` (SHARD-v2 R73 at N > 1, R60 §4).
    async fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, shard: ShardId) -> Result<()> {
        self.log.restore_reactions(cut, cap, marker, shard).await
    }

    async fn grant_erase_xact(&self, ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        self.grant_erase_xact_for(ask, false).await?.ok_or_else(|| stale("Home owes work before the erase grant"))
    }

    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> {
        Home::ask_erase_turn(self, ask)
    }

    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> {
        Ok(Home::await_erase_turn(self, ask).await)
    }

    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> {
        Home::withdraw_erase_turn(self, ask);
        Ok(())
    }

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> {
        self.grant_xact_for(ask, false).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant through home's log answers every ask"))
    }

    async fn xact_ready(&self, v: Version) -> Result<()> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            {
                let state = self.lock();
                if let Some(ready) = state.xacts.ready(v) {
                    ready?;
                    if state.global_prefix_ready(v) {
                        return Ok(());
                    }
                }
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a coordinator waited on its participants"));
            }
        }
    }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            if let Some(end) = self.lock().xacts.end(v) {
                return Ok(end);
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a cross-shard transaction waited on its end"));
            }
        }
    }

    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> {
        let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a reader asked for a Mark"))?;
        let target = {
            let state = home.lock();
            let target = through.min(state.sequencer.last());
            if state.marks.durable_w() >= target {
                return Ok(state.marks.durable_w());
            }
            target
        };
        let _turn = home.principal_marks.enter(principal)?;
        home.mark_through(target).await
    }

    async fn register(&self, held: Option<u64>) -> Result<Registration> {
        let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a reader registered"))?;
        Ok(home.register_lease(held))
    }

    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        self.take_read_lease_at(shards, at, std::time::Instant::now).await
    }

    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> { self.lock().read_leases.renew(id, std::time::Instant::now()) }

    async fn release_read_lease(&self, id: u64) -> Result<()> {
        self.lock().read_leases.release(id);
        Ok(())
    }

    async fn certify_cut(&self) -> Result<Version> {
        let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a reader asked for a certified cut"))?;
        home.certified_cut().await
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> {
        let state = self.lock();
        // A frame at or above `through` makes every lower version of the stream final: home appends a stream's frames
        // only above its last (V1), so an unwritten lower grant can only be a hole.
        let streamed = state.streams.get(&shard).is_some_and(|head| *head >= through);
        let unwritten = state.outstanding.get(&shard).is_some_and(|outstanding| outstanding.range(..=through).next().is_some());
        // A participant of a transaction at or below `through` is complete through it only once its copy lands (X4, V5).
        let slotted = state.xacts.open_through(shard, through);
        // Stage 2: an append to the shard's own log whose outcome was lost may still land until it is resolved.
        if Self::below_lost_lease(&state, shard, through) || state.own.lost_through(shard, through) {
            return Ok(false);
        }
        // A version not yet taken may still be granted at or below `through`.
        Ok(!slotted && (streamed || (through <= state.sequencer.last() && !unwritten)))
    }
}

#[cfg(test)]
mod group_tests {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::PlacedRecord as Record;
    use rtdb_value::coord::WriterEpoch;
    use rtdb_value::coord::Version;
    use tokio::sync::oneshot;

    use crate::{AppendTerms, FrameBatch, ShardFrame};
    use super::{GROUP_FRAMES, Queued, take_group};

    fn queued(shard: u32, frames: usize) -> Queued {
        let frames = (0..frames).map(|offset| ShardFrame::record(Version(offset as u64 + 1), Record::Beacon)).collect();
        let batch = FrameBatch {
            shard: ShardId(shard), epoch: 1, home_epoch: WriterEpoch(7), frames, released: Vec::new(),
            terms: AppendTerms { admit_before: None },
        };
        Queued { batch, reply: oneshot::channel().0, on_behalf: false, fence_read: None }
    }

    fn shards(group: &[Queued]) -> Vec<u32> { group.iter().map(|queued| queued.batch.shard.0).collect() }

    /// Home's group commit takes the queue in arrival order across shards, up to today's group size.
    #[test]
    fn a_group_takes_the_queue_in_arrival_order_up_to_its_size() {
        let mut queue = vec![queued(1, 2), queued(2, 1), queued(0, 1), queued(3, 1)];
        assert_eq!(shards(&take_group(&mut queue)), vec![1, 2, 0, 3], "every batch within the size is one group");
        assert!(queue.is_empty());

        let mut queue = vec![queued(1, GROUP_FRAMES - 1), queued(2, 2), queued(3, 1)];
        assert_eq!(shards(&take_group(&mut queue)), vec![1], "a batch that would pass the group size waits for the next");
        assert_eq!(shards(&take_group(&mut queue)), vec![2, 3]);

        let mut queue = vec![queued(1, GROUP_FRAMES + 5), queued(2, 1)];
        assert_eq!(shards(&take_group(&mut queue)), vec![1], "the first batch is taken whatever its size");
    }
}
