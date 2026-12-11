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

use std::{collections::{BTreeMap, BTreeSet, VecDeque}, future::Future, num::NonZeroU32, sync::{Arc, Mutex, Weak, atomic::AtomicU64}};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::{AdoptedTail, PlaceRange, ShardId, ShardRecord}};
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::history::{PlaceOwner, PlacedRange, ShardPlacement};
use rtdb_value::coord::WriterEpoch;
use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::{error::{Anomaly, Result}, id::Place, coord::Version, timestamp::Timestamp};
use tokio::sync::{Notify, oneshot, watch};

use rtdb_writer::sequencer::{GlobalGate, GrantRequest, Predecessor, Seat, Sequencer, Slots};
use super::gate::{Armed, Reach};
use crate::OwnerPort as _;
use crate::owner::home::log::{HomeAppended, HomeLog, LoggedFrame};
use crate::{
    Bound, CommittedFrame, FrameBatch, Forwarded, GlobalRecord, GrantAsk, Granted, ReadLeaseGrant, Registration, Reopened, ShardFrame, ShardGrant, ShardPort,
    XactAsk, StreamRound, stale,
};
use super::xacts::{Owed, Predicted, XactEnd, XactLedger};

mod adoption;
mod tenure;
pub use tenure::FenceRead;
pub(crate) use tenure::FenceOpener;
mod cursor_holds;
mod control;
mod failover;
mod flush_mail;
mod handed;
mod issued;
mod loss;
mod mark;
mod named_floors;
mod own;
pub(crate) mod span;
mod read_leases;
mod reservations;
mod restoring;
mod scope_mail;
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
pub use read_leases::{READ_LEASE_MAX, READ_LEASE_TTL};
pub use reservations::TurnOrder;
pub use scope_mail::{SCOPE_MAIL_WAIT, SCOPE_REPORTS_HELD};
pub use staging_mail::{STAGING_WAIT, StagingWork};

/// Home's runtime for one database: shard 0, the owner of `HOME` and of every global record.
pub struct Home {
    /// Home itself, for the port's calls that begin a global record ([`OwnerPort::reopen`]'s fence).
    this: Weak<Home>,
    log: Arc<dyn HomeLog>,
    stream: FrameCoordinates,
    state: Mutex<HomeState>,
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
    scope_mail: scope_mail::ScopeMail,
    /// The flushes home owes the owners whose durable roots must cover a version (SHARD-v2 R60 S3, F2).
    flush_mail: flush_mail::FlushMail,
    /// The named history holds every owner keeps as a durable floor of its own, and which owner took which set (R76).
    named_floors: named_floors::FloorMail,
}

struct HomeState {
    sequencer: Sequencer,
    grant_bounds: crate::multi::grant_vector::GrantBounds,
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
    /// Home's versions that hold a global record that gates, or may, and have not committed: the V6′ gate, which holds
    /// each shard's grants back by what the record concerns (SHARD-v2 §5).
    armed: Armed,
    /// The global records home began itself ([`Home::begin_global`]) and has not yet appended or released: home's
    /// writer's batches above one of them wait in `deferred`.
    begun: BTreeSet<Version>,
    /// Home's own armed frames whose append's outcome was lost, by version: each stays armed (the gate stays shut) until
    /// home reads its stream back and learns whether the frame landed ([`Home::recover_lost`], V6).
    lost_globals: BTreeMap<Version, LostGlobal>,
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
    control_tail: Option<(Version, u32)>,
    tenure_start: u64,
    /// The cross-shard transactions in flight (SHARD-v2 §4).
    xacts: XactLedger,
    /// Stage 2: the version lease, and what home owes the shards that write their own logs (V7, §6.8).
    own: own::OwnStreams,
    /// The Marks home wrote (SHARD-v2 §3).
    marks: mark::MarkLedger,
    /// The issued bounds home asked raised and no durable Mark carries yet (SHARD-v2 R60 §1 F1).
    issued: issued::IssuedLedger,
    /// The retention leases of pinned cuts over owners their reader cannot pin in memory (SHARD-v2 ix-interface 2, A21).
    read_leases: read_leases::ReadLeases,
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
    declared: BTreeMap<ShardId, loss::Declared>,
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
            self.begun.remove(&version);
        }
        self.begun.len() != begun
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
            | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. } | ShardRecord::ScanCovered { .. })) = record {
            match self.meta.fold_shard_record(stage_2, version.0) {
                Ok(meta) => self.meta = meta,
                Err(error) => tracing::error!(%error, "Home's log holds a stage-2 record its placement map refuses"),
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
            // SHARD-v2 R60 §3: the restore fences the reservation book at its own record, as every replay's placement map does.
            self.meta = self.meta.fence_reservations(version.0, restored.position.0, Some(restored.cap))
                .restored_at_position(version.0, lsn.0);
            if let Some(fence) = self.meta.shard_placement().reservation_fence() {
                self.reservations.restored(fence);
            }
        }
        if let Ok(Some(raised)) = sections.decode_section::<rtdb_fold_persisted::sections::HistoryFloorRaised>() {
            let placement = self.meta.shard_placement().prune_mark_fold(raised.position.0);
            self.meta = self.meta.with_shard_placement(placement);
        }
        stage_2_record
    }

    fn fold_placed_tables(&mut self, version: Version, tables: Option<BTreeSet<u32>>) {
        if let Some(tables) = tables {
            let placement = self.meta.shard_placement().with_placed_tables(tables, version.0);
            self.meta = self.meta.with_shard_placement(placement);
        }
    }

    /// Home learned the outcome of its lost frame at `version` ([`Home::recover_lost`]): `landed` is the frame read
    /// back, or `None` where it never landed. A landed one is folded as an appended frame is and, when it ships, joins
    /// the shipped list in version order; either way the version leaves the gate (V6).
    fn recovered_global(&mut self, version: Version, landed: Option<CommittedFrame>) {
        let Some(lost) = self.lost_globals.remove(&version) else { return };
        if let Some(frame) = landed {
            self.fold_placed_tables(version, lost.placed_tables);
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
    if matches!(record, Record::Shard(ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. })) {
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
    let entry = probe(record, sections);
    rtdb_tx::log_entry::gates_shard_grants(&entry).unwrap_or(true) || rtdb_tx::log_entry::folds_on_shards(&entry).unwrap_or(true)
}

/// Whether `sections` carry a `HistoryFloorRaised` (SHARD-v2 A13): the visible-class global a shard acknowledges.
pub(crate) fn floor_raised(sections: &rtdb_history::Entry) -> bool {
    sections.section(<rtdb_fold_persisted::sections::HistoryFloorRaised as rtdb_value::schema::Schema>::NAME).is_some()
}

/// `record` / `sections` as an entry a classifier reads.
fn probe(record: &Record, sections: &rtdb_history::Entry) -> rtdb_log::segment_log::Entry<Record> {
    rtdb_log::segment_log::Entry {
        epoch: WriterEpoch(1),
        record: record.clone(),
        fork: None,
        sections: sections.clone(),
        witnessed: Vec::new(),
        coordinates: FrameCoordinates::default(),
    }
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
        _ => rtdb_tx::log_entry::gates_shard_grants(&probe(record, sections)).unwrap_or(true).then_some(Reach::Visible),
    }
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
        let fences = tenure::FenceOpen::new(meta.fence_incarnation());
        // SHARD-v2 §5.1 K8: every scoped grant the log recorded is a scoped transaction, decided by its `Xact` or voided by its
        // coordinator's installed end; a successor rebuilds them before it raises any mark.
        let mut xacts = xacts;
        for (&v, grant) in meta.shard_placement().unit_scopes().grants() {
            xacts.scope(Version(v), grant.scope());
        }
        // V7: a home over a log whose Marks hold a version lease resumes above both its bounds, since a shard writing its own
        // log may hold any version and time below them, and takes no such shard as complete through the old lease
        // until its stream holds a frame above it. It writes a lease of its own before granting any such shard.
        let lease = meta.shard_placement().lease();
        let last = lease.map_or(last, |lease| last.max(Version(lease.through_version)));
        let last_time = match lease {
            Some(lease) => Some(last_time.map_or(Timestamp(lease.through_micros), |time| time.max(Timestamp(lease.through_micros)))),
            None => last_time,
        };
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
        let mut grant_bounds = crate::multi::grant_vector::GrantBounds::default();
        grant_bounds.note(ShardId::HOME, last);
        for shard in meta.shard_placement().shards() {
            grant_bounds.note(shard, last);
        }
        let cursors = cursor_holds::CursorHolds::resumed(meta.pins());
        // R76: the named holds the head holds live, stamped at the newest version home resumes above, which every owner takes again.
        let named_floors = named_floors::FloorMail::resumed(rtdb_writer::plane::NamedFloors::of(&meta, last));
        // R40, V9′: the book is rebuilt from the turns the log's records hold live (a ticket the old home issued is honoured), and its
        // sequence resumes above the newest durable bound and every turn, so no ticket names two reservations.
        let reservations = reservations::Reservations::resumed(meta.shard_placement());
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            log,
            stream,
            spans: span::SpanQueue::new(),
            principal_marks: Default::default(),
            resumed_through: last,
            state: Mutex::new(HomeState {
                sequencer: Sequencer::home(home_epoch, last),
                grant_bounds,
                previous: last_time,
                commit_ts,
                meta,
                appended: last,
                streams: home_stream.map(|version| (ShardId::HOME, version)).into_iter().collect(),
                outstanding: BTreeMap::new(),
                armed,
                begun: BTreeSet::new(),
                lost_globals,
                globals,
                globals_applied: BTreeMap::new(),
                forwarded: BTreeMap::new(),
                queue: Vec::new(),
                deferred: Vec::new(),
                appending: false,
                controls: VecDeque::new(),
                control_tail,
                tenure_start: last.0.saturating_add(1),
                xacts,
                own: own::OwnStreams { unknown_through, ..Default::default() },
                marks: mark::MarkLedger::resumed(Version(meta_mark_w)),
                issued: issued::IssuedLedger::default(),
                read_leases: read_leases::ReadLeases::default(),
                cursors,
                times: times::VersionTimes::default(),
                registry: failover::Registry::seeded(awaiting),
                reservations,
                takeover,
                scoped_marked: Version(0),
                erased_through,
                restoring: None,
                declared: BTreeMap::new(),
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
            scope_mail: scope_mail::ScopeMail::default(),
            flush_mail: flush_mail::FlushMail::default(),
            named_floors,
        })
    }

    pub(crate) async fn admit_span(&self, principal: [u8; 32]) -> Result<Arc<span::SpanTurn>> {
        let turn = self.spans.admit(principal).await?;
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
    pub fn begin_prepare(self: &Arc<Self>, shard: ShardId, home_database: uuid::Uuid) -> Result<(PendingGlobal, uuid::Uuid)> {
        let mut pending = self.begin_global(Record::Shard(ShardRecord::Prepare { shard, database: uuid::Uuid::nil() }))?;
        let database = crate::multi::remote::topology::database_of(home_database, shard, pending.version);
        pending.record = Some(Record::Shard(ShardRecord::Prepare { shard, database }));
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
        let visible = rtdb_tx::log_entry::gates_shard_grants(&probe(&Record::Beacon, sections)).unwrap_or(true);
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
        if matches!(&record, Record::Shard(ShardRecord::ScanCovered { .. }))
            && (state.xacts.holds(ShardId::HOME) || state.outstanding.get(&ShardId::HOME).is_some_and(|versions| !versions.is_empty()))
        {
            return Err(home_slot_held());
        }
        if after_slot && let Record::Shard(ShardRecord::Place { places, shard, .. }) = &record {
            // A `Place` involves the shard it gives to, home, and each current owner of a range it moves.
            let placement = state.meta.shard_placement();
            let involved = std::iter::once(*shard).chain([ShardId::HOME])
                .chain(places.iter().flat_map(|range| placement.range_owners(&PlacedRange::from(range))));
            if involved.into_iter().any(|shard| state.xacts.holds(shard)) {
                return Err(home_slot_held());
            }
        }
        if after_slot && restored_cap(&sections)?.is_some() && state.xacts.holds(ShardId::HOME) {
            return Err(home_slot_held());
        }
        if matches!(&record, Record::Shard(ShardRecord::Adopted { .. })) && state.xacts.holds(ShardId::HOME) {
            return Err(home_slot_held());
        }
        let epoch = state.sequencer.home_epoch();
        let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
        let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
        // A control record takes a version but no time (SHARD-v1 §5).
        let reach = gate.then(|| reach_of(state.meta.shard_placement(), &record, &sections)).flatten();
        // SHARD-v2 R60 M2: no gating global begins whose A20 set holds an undecided `Xact` naming an owner past X8.
        if reach.is_some() {
            state.check_reachable(&record)?;
        }
        // SHARD-v2 R60 §1 F1: a `Place` is a version at which its receiver receives a record.
        let receiver: Vec<ShardId> = match &record {
            Record::Shard(ShardRecord::Place { shard, .. }) => vec![*shard],
            _ => Vec::new(),
        };
        let version = self.take(&mut state, seat, GlobalGate::Owner, &ask, false, &receiver)?[0].version;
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

    async fn place_record(
        self: &Arc<Self>, places: Vec<PlaceRange>, shard: ShardId, epoch: u64, seat: Option<String>, after_slot: bool,
    ) -> Result<Bound> {
        self.admit_shard_schemas().await?;
        self.begin_waiting(Record::Shard(ShardRecord::Place { places, shard, epoch, seat }), rtdb_history::Entry::default(), true, after_slot).await?.commit().await
    }

    /// Appends the `SchemaAdmitted` of the lazy families this build writes (the placement map's, `rtdb.fold.ShardPlacementSnapshot`)
    /// the first time the database runs a shard, before any Mark can be written, and never again: home's metadata holds
    /// the admission from its landing on, and from a resume's frames. A database of one stream never places, so never
    /// admits it.
    pub(crate) async fn admit_shard_schemas(self: &Arc<Self>) -> Result<()> {
        let admission = {
            let state = self.lock();
            state.meta.admitted_schemas().lazy_admissions(&rtdb_fold_persisted::catalog::roots::host_inventory())?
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
    ///
    /// A shard whose writer runs on another node names the successor's node as `seat`: the same `Place` that bumps the
    /// epoch records it (SHARD-v2 R4). A shard in home's process has none.
    pub async fn fence(self: &Arc<Self>, shard: ShardId, seat: Option<String>) -> Result<u64> {
        let (places, epoch) = {
            let state = self.lock();
            let placement = state.meta.shard_placement();
            let epoch = placement.epoch(shard).filter(|_| shard != ShardId::HOME)
                .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_INVALID, "Only a placed shard other than home is fenced"))?;
            (placement.ranges_of(shard), epoch)
        };
        let next = epoch.checked_add(1).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard's epoch is exhausted"))?;
        let places = places.iter().map(place_range).collect();
        // Not held behind a slot: a slot its dead coordinator never settled is voided by this very fence
        // ([`Self::install_end`]), and the fence moves no place, only the epoch.
        let fenced = self.place_record(places, shard, next, seat, false).await?;
        // Every version granted to the old epoch is below the fence, since the gate held the shard's grants while the
        // `Place` was in flight: each is a hole now, which completeness no longer waits for (V5).
        if let Some(outstanding) = self.lock().outstanding.get_mut(&shard) {
            outstanding.retain(|version| *version > fenced.through);
        }
        self.install_end(shard, next).await?;
        // R60 M2: a successor seat answers for the shard again.
        self.lock().unreachable.remove(&shard);
        Ok(next)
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
            // Stage 2: the coordinator's own log, whose end its failover fixed (§6.6, the successor's segment end).
            match self.stream_log(coordinator).stream_end(coordinator, Version(first.0.saturating_sub(1))).await {
                Ok(frames) => {
                    let mut state = self.lock();
                    for frame in frames.iter().filter(|frame| matches!(frame.record, Record::Shard(ShardRecord::Xact { .. }))) {
                        state.xacts.landed(coordinator, &frame.record);
                    }
                }
                // A log that reads no stream back loses no append's outcome to read: what home holds is the log.
                Err(error) if crate::is_unsupported(&error) => {}
                Err(error) => return Err(error),
            }
        }
        let lead = {
            let mut state = self.lock();
            state.xacts.installed(coordinator, epoch);
            self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if lead {
            self.lead().await;
        }
        Ok(())
    }

    /// Reconciles lost endings against the final log prefix. Same-seat unknown outcomes are settled by the
    /// appender before releasing its slot. A resumed home already reads from the successor's installed end.
    pub(crate) async fn recover_lost(self: Arc<Self>) {
        let nothing_lost = {
            let state = self.lock();
            state.xacts.lost().is_empty() && state.lost_globals.is_empty()
        };
        if nothing_lost {
            return;
        }
        let end = match self.log.settled_end().await {
            Ok(end) => end,
            Err(error) => {
                tracing::warn!(%error, "Home could not read its settled end");
                return;
            }
        };
        let mut pushed = false;
        let lost = self.lock().xacts.lost();
        for (shard, v, after) in lost {
            let read = self.log.stream_end_at(shard, after, end).await;
            let mut state = self.lock();
            match read {
                Ok(frames) => {
                    let ended = frames.into_iter().find(|frame| matches!(&frame.record,
                        Record::Shard(ShardRecord::Copy { v: at, .. }) if *at == v.0));
                    match ended {
                        Some(frame) => {
                            state.xacts.landed(shard, &frame.record);
                            let head = state.streams.entry(shard).or_insert(frame.version);
                            *head = (*head).max(frame.version);
                            state.forwarded.entry(shard).or_default().push(frame);
                            pushed = true;
                        }
                        None => state.xacts.not_landed(shard, v),
                    }
                }
                // A log that reads no stream back holds only what its appends answered: the lost one did not land.
                Err(error) if crate::is_unsupported(&error) => state.xacts.not_landed(shard, v),
                Err(error) => tracing::warn!(%error, shard = shard.0, "Home could not read back a participant's lost copy"),
            }
        }
        // V6: home's own frames that may gate, whose append's outcome was lost, are read back the same way: one found is
        // folded and shipped, one not found never landed, and either leaves the gate.
        let lost_globals: Vec<(Version, Version)> = self.lock().lost_globals.iter().map(|(version, lost)| (*version, lost.after)).collect();
        for (version, after) in lost_globals {
            let read = self.log.stream_end_at(ShardId::HOME, after, end).await;
            let mut state = self.lock();
            match read {
                Ok(frames) => state.recovered_global(version, frames.into_iter().find(|frame| frame.version == version)),
                // A log that reads no stream back holds only what its appends answered: the lost one did not land.
                Err(error) if crate::is_unsupported(&error) => state.recovered_global(version, None),
                Err(error) => tracing::warn!(%error, version = version.0, "Home could not read back its own lost global record"),
            }
        }
        let lead = {
            let mut state = self.lock();
            (self.queue_due(&mut state) || state.control_ready()) && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if pushed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        if lead {
            self.lead().await;
        }
    }

    /// The restorable floor in force on home's own database, which the root home publishes records
    /// (`RootPublish::writer_history_floor`).
    pub async fn restorable_floor(&self) -> Result<u64> { self.log.restorable_floor().await }

    /// Appends `count` records of home's own stream as one group with the log to itself (SHARD-v1 §8 "Flush"): once no
    /// append runs and no global record home began is in flight, home takes `count` versions, which take no time, and
    /// the log positions they will land at, consecutive from the log's next; `build` makes the records from those
    /// `(version, log position)` slots, and they are appended alone, so nothing of another stream lies between them.
    /// Home's root publication needs that: its `RootPublish` names the log position of the record before it, which a
    /// group shared with other shards would not fix. Every other submission waits behind it and is drained after.
    /// Returns where the group landed, and what `build` returned beside the records.
    ///
    /// With `chain`, `(chain, from)`, the chain of the newest root and the log position after the record it covers, a
    /// group closing with a `RootPublish` appends it on its own once the records before it are durable, carrying
    /// `chain` linked over every frame from `from` through the record it covers, as today's flush links it
    /// (`FlushRead::chain_at`); the chain sealed is returned. Without one, the records' chains are appended as built.
    pub async fn append_exclusive<T, F, Fut>(
        self: &Arc<Self>, count: usize, chain: Option<([u8; 32], Lsn)>, build: F,
    ) -> Result<(Bound, T, Option<[u8; 32]>)>
    where
        F: FnOnce(Vec<(Version, Lsn)>) -> Fut,
        Fut: Future<Output = Result<(Vec<rtdb_history::Entry>, T)>>,
    {
        if count == 0 {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appends no empty group"));
        }
        if count > GROUP_FRAMES {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home's exclusive group holds more frames than a group may"));
        }
        let (versions, first) = loop {
            let mut idle = std::pin::pin!(self.idle.notified());
            idle.as_mut().enable();
            {
                let mut state = self.lock();
                if !state.appending && state.begun.is_empty()
                    && state.outstanding.get(&ShardId::HOME).is_none_or(BTreeSet::is_empty)
                {
                    state.appending = true;
                    let epoch = state.sequencer.home_epoch();
                    let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
                    let floor = state.previous.unwrap_or(Timestamp::MIN);
                    let asks = vec![GrantRequest::observed(floor, false); count];
                    match self.take(&mut state, seat, GlobalGate::Owner, &asks, false, &[]) {
                        Ok(grants) => break (grants.iter().map(|grant| grant.version).collect::<Vec<_>>(), self.log.next()),
                        Err(error) => {
                            state.appending = false;
                            self.idle.notify_waiters();
                            return Err(error);
                        }
                    }
                }
            }
            idle.await;
        };
        let slots: Vec<(Version, Lsn)> = versions.iter().enumerate().map(|(offset, version)| (*version, Lsn(first.0 + offset as u64))).collect();
        let built = build(slots.clone()).await;
        let appended = match built {
            Ok((mut records, value)) if records.len() == count => {
                let epoch = self.home_epoch();
                let batch = FrameBatch { terms: Default::default(), shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch, frames: Vec::new(), released: Vec::new() };
                // Each entry is a frame of section families (Pass B); an empty one is a `Beacon`.
                let logged = slots.iter().zip(records.iter()).map(|((version, at), sections)| {
                    coordinates(&batch, *version, *at).map(|coordinates| LoggedFrame::sections(coordinates, sections.clone()))
                }).collect::<Result<Vec<_>>>();
                match logged {
                    Ok(logged) => match self.append_rooted(logged, chain).await {
                        Ok((appended, Some(sealed))) => match records.pop().map(|last| sealed_root(last, sealed)).transpose() {
                            Ok(last) => {
                                records.extend(last);
                                Ok((appended, records, value, Some(sealed)))
                            }
                            Err(error) => Err(error),
                        },
                        Ok((appended, None)) => Ok((appended, records, value, None)),
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                }
            }
            Ok(_) => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home's exclusive group builds one record per slot")),
            Err(error) => {
                // Nothing was appended: every version is a hole.
                self.release(ShardId::HOME, &versions);
                self.lead().await;
                return Err(error);
            }
        };
        let result = {
            let mut state = self.lock();
            let last = versions[count - 1];
            state.appended = state.appended.max(last);
            let stream = state.streams.entry(ShardId::HOME).or_insert(last);
            *stream = (*stream).max(last);
            if let Some(outstanding) = state.outstanding.get_mut(&ShardId::HOME) {
                for version in &versions {
                    outstanding.remove(version);
                }
            }
            if appended.is_ok() {
                // No begun record is in flight while the group holds the log, so none resumes here.
                let armed = state.armed.len();
                state.passed(ShardId::HOME, last);
                if state.armed.len() != armed {
                    self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                }
            }
            match appended {
                Ok((HomeAppended { seal, upper }, records, value, sealed)) => {
                    for ((version, lsn), sections) in slots.iter().zip(records) {
                        state.forwarded.entry(ShardId::HOME).or_default()
                            .push(CommittedFrame { version: *version, lsn: *lsn, record: Record::Beacon, sections });
                    }
                    Ok((Bound { lsn: slots[count - 1].1, seal, through: last, upper }, value, sealed))
                }
                // Any of the group may be appended: home's stream goes on above its versions.
                Err(error) => Err(error),
            }
        };
        // Drains what queued meanwhile, and leaves the log idle.
        self.lead().await;
        result
    }

    /// The newest keeper-witnessed lower bound a frame of home's log carries ([`OwnerPort::carried_witness`]).
    pub(crate) fn carried_witness(&self) -> Option<Timestamp> { self.log.carried_witness() }

    /// The newest lower bound the next frame home appends carries. Read inside [`Self::append_exclusive`]'s build, with the
    /// log to the group, it is what the group's first frame carries.
    pub(crate) fn pending_witness(&self) -> Option<Timestamp> { self.log.pending_witness() }

    /// Appends `logged`, home's exclusive group. With `chain`, a closing `RootPublish` that covers the record right
    /// before it is appended alone after the rest, its chain linked through that record; the group holds the log, so
    /// nothing lands between the two appends. Returns the last append's commit and the chain sealed.
    async fn append_rooted(
        &self, mut logged: Vec<LoggedFrame>, chain: Option<([u8; 32], Lsn)>,
    ) -> Result<(HomeAppended, Option<[u8; 32]>)> {
        // A `RootPublish` is a catalog section (Pass B).
        let closes = logged.len() > 1
            && logged.last().is_some_and(|frame| frame.sections.section(<rtdb_fold_persisted::sections::RootPublish as rtdb_value::schema::Schema>::NAME).is_some());
        let (Some((seed, from)), true) = (chain, closes) else {
            return self.append_versioned(logged).await.map(|appended| (appended, None));
        };
        let Some(mut root) = logged.pop() else { unreachable!("a closing RootPublish") };
        let Some(rtdb_fold_persisted::sections::RootPublish(publish)) = root.sections.decode_section()? else {
            unreachable!("a closing RootPublish")
        };
        let at = self.log.next().0 + logged.len() as u64;
        if publish.through.0.checked_add(1) != Some(at) || from.0 > at {
            return Err(Anomaly::from_code(rtdb_writer::errors::FLUSH_CHAIN, "Home's RootPublish covers another record than the one before it"));
        }
        self.append_versioned(logged).await?;
        let sealed = self.log.chain(seed, from, Lsn(publish.through.0)).await?;
        root.sections = sealed_root(std::mem::take(&mut root.sections), sealed)?;
        let appended = self.append_versioned(vec![root]).await?;
        Ok((appended, Some(sealed)))
    }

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
        self.mark_through(granted).await?;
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
    /// the shard in memory holds its retention here. The shard's seat keeps its own log (`trim_due`) while one is held, and a
    /// history floor raise is clamped to it ([`Home::read_floors`]). A lease that lapsed holds nothing. `None` where none is live.
    ///
    /// A live change-feed cursor hold clamps every shard too ([`Home::hold_cursor`], SHARD-v2 R62): the lower of the two.
    pub fn read_floor(&self, shard: ShardId) -> Option<Version> {
        let lo = self.log.witnessed_lower();
        let state = self.lock();
        [state.read_leases.floor(shard, std::time::Instant::now()), state.cursors.floor(lo)].into_iter().flatten().min()
    }

    /// [`ShardPort::take_read_lease`] as of `now`: the lease clock is an argument, so a test lets a lease lapse without waiting for
    /// its whole ttl. Only liveness reads it, never what a cut reads.
    pub fn take_read_lease_at(&self, shards: BTreeSet<ShardId>, at: Version, now: std::time::Instant) -> ReadLeaseGrant {
        self.lock().read_leases.take(shards, at, now)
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
        state.own.unknown_through.get(&shard).is_some_and(|floor| v <= *floor)
            && !state.streams.get(&shard).is_some_and(|head| *head >= v)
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

    /// Whether `(shard, epoch)` and `home_epoch` are current (V9) under the placement map of `meta`.
    fn current(state: &HomeState, meta: &DbHead, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> bool {
        let home = state.sequencer.home_epoch();
        home_epoch == home && if shard == ShardId::HOME {
            epoch == home.0
        } else {
            meta.shard_placement().epoch(shard) == Some(epoch)
        }
    }

    /// Grants `asks` to `seat` and takes the grant at once, so no other shard is granted the same versions (V1).
    /// A grant that assigns no time (a control record's) leaves the database-wide predecessor where it was. `named` are the
    /// shards other than the seat at which the versions owe or receive a record (a transaction's participants, a `Place`'s
    /// receiver): each writing its own log, as the seat, takes nothing above its durable issued bound (SHARD-v2 R60 §1 F1).
    fn take(&self, state: &mut HomeState, seat: Seat, gate: GlobalGate, asks: &[GrantRequest], timed: bool, named: &[ShardId])
        -> Result<Vec<rtdb_writer::sequencer::Grant>>
    {
        let after = Predecessor { next_lsn: self.log.next(), time: state.previous };
        let grants = state.sequencer.grant_to(seat, self.stream, after, gate, asks)?;
        // One round of the sequencer: it shortens the gap after the last gate window, whose waiting global wakes on it.
        let in_gap = state.armed.in_gap();
        state.armed.tick();
        if in_gap {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        // V7: a shard writing its own log takes nothing past home's version lease.
        let issued = state.issued_shards(seat.shard, named);
        let last = grants.iter().map(|grant| grant.last()).max();
        if state.meta.shard_placement().stream_of(seat.shard).is_some()
            && let Err(error) = self.check_lease(state, &grants)
        {
            // R60 F1: the renewal that unblocks the take raises its shards' issued bounds with the lease it carries.
            if let Some(last) = last.filter(|_| own::is_lease_due(&error)) {
                state.want_issued(&issued, last);
            }
            return Err(error);
        }
        // R60 F1: nor past the durable issued bound of a shard writing its own log that the versions name.
        if let Some(last) = last {
            self.check_issued(state, &issued, last)?;
        }
        if let Some(last) = grants.last() {
            state.sequencer.took(last.last());
        }
        if let Some(time) = grants.iter().rev().find_map(|grant| grant.time.ok()).filter(|_| timed) {
            state.previous = Some(time);
        }
        // The one version line's time at each timed grant: what a pinned cut reads at, whichever owners it touches.
        if timed {
            for grant in &grants {
                if let Some(time) = grant.time.ok() {
                    state.times.grant(grant.version, time);
                }
            }
        }
        if let Some(last) = last {
            state.grant_bounds.note(seat.shard, last);
        }
        // A framed grant records its decision at the terminal. Its serialization point has no separate frame.
        let outstanding = state.outstanding.entry(seat.shard).or_default();
        for grant in &grants {
            outstanding.insert(grant.terminal.unwrap_or(grant.version));
        }
        Ok(grants)
    }

    /// Releases versions `shard` was granted and leaves unwritten; a released global version opens the gate, and a
    /// released begun record lets home's deferred submissions go on.
    fn release(self: &Arc<Self>, shard: ShardId, versions: &[Version]) {
        let (opened, lead) = {
            let mut state = self.lock();
            if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                for version in versions {
                    outstanding.remove(version);
                }
            }
            let before = state.armed.len();
            let resumed = shard == ShardId::HOME && !versions.is_empty();
            if resumed { state.settle_home(versions.iter().copied()); }
            let opened = state.armed.len() != before || state.armed.in_gap();
            let mut lead = false;
            if resumed && !state.deferred.is_empty() {
                state.requeue_deferred();
                lead = !std::mem::replace(&mut state.appending, true);
            }
            // A released version may be the last one a cross-shard participant's owed frame waited on.
            if self.queue_due(&mut state) {
                lead |= !std::mem::replace(&mut state.appending, true);
            }
            if state.control_ready() {
                lead |= !std::mem::replace(&mut state.appending, true);
            }
            (opened, lead)
        };
        if opened || shard == ShardId::HOME && !versions.is_empty() {
            self.idle.notify_waiters();
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        if lead {
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    let home = Arc::clone(self);
                    drop(runtime.spawn(async move { home.lead().await }));
                }
                // With no runtime to drain it, the queue waits for the next submission, which leads.
                Err(_) => self.lock().appending = false,
            }
        }
    }

    async fn submit_ordered(&self, batch: FrameBatch, fence_read: Option<FenceRead>) -> Result<Option<Bound>> {
        if batch.shard != ShardId::HOME {
            return Err(stale("A shard other than home appends to its own database, never to home's log"));
        }
        let (reply, answer) = oneshot::channel();
        let lead = {
            let mut state = self.lock();
            state.queue.push(Queued { batch, reply, on_behalf: false, fence_read });
            !std::mem::replace(&mut state.appending, true)
        };
        if lead {
            self.lead().await;
        }
        answer.await.map_err(|_| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home dropped a submission it queued"))?
    }

    /// Drains Home and Control groups through the same physical appender.
    async fn lead(&self) {
        enum Round {
            Home(Vec<Queued>),
            Control(Vec<control::Requested>),
        }
        let mut control_just_ran = false;
        loop {
            let round = {
                let mut state = self.lock();
                if (!control_just_ran || state.queue.is_empty()) && state.control_ready() {
                    Round::Control(state.take_controls())
                } else if !state.queue.is_empty() {
                    Round::Home(take_group(&mut state.queue))
                } else {
                    state.appending = false;
                    self.idle.notify_waiters();
                    return;
                }
            };
            control_just_ran = match round {
                Round::Home(queued) => {
                    self.append_group(queued).await;
                    false
                }
                Round::Control(queued) => {
                    self.append_control_round(queued).await;
                    true
                }
            };
        }
    }

    /// Checks each queued batch in arrival order, appends every accepted frame as one group in version order, and
    /// answers each batch. Home's own batch that lies above a begun global record outside the group is deferred.
    // Boxed: `lead` spawns itself through here, and the boxed future's `Send` breaks the cycle in that proof.
    fn append_group(&self, queued: Vec<Queued>) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
        let mut accepted = Vec::with_capacity(queued.len());
        // Whether each accepted batch is one home appends on its shard's behalf (SHARD-v1 §6.8).
        let mut behalf: Vec<bool> = Vec::with_capacity(queued.len());
        let mut frames = Vec::new();
        let mut resumed = false;
        // Whether an ending home appends on a participant's behalf was refused and is retried in the next group.
        let mut retry = false;
        // Read once before the group is checked, right before its append, as today's append reads it (SHARD-v1 §5).
        let lower = self.log.witnessed_lower();
        let fence = self.log.census_fence().await;
        {
            let mut state = self.lock();
            if let Ok(Some(fence)) = fence {
                state.commit_ts = state.commit_ts.max(fence);
            }
            // The versions of home's stream this group settles: a begun record among them does not defer the rest.
            let in_group: BTreeSet<Version> = queued.iter().filter(|queued| queued.batch.shard == ShardId::HOME)
                .flat_map(|queued| queued.batch.frames.iter().map(|frame| frame.version).chain(queued.batch.released.iter().copied()))
                .collect();
            // The placement map as the group's own `Place` records leave it, which later batches of the group are
            // checked against, so a fenced epoch's frame queued after its fence is refused.
            let grouped_fence_edit = queued.iter().any(|queued| queued.fence_read.is_some())
                && queued.iter().flat_map(|queued| &queued.batch.frames).any(|frame| {
                    frame.sections.section(<rtdb_fold_persisted::history::FenceEdits as rtdb_value::schema::Schema>::NAME).is_some()
                });
            let mut group_meta: Option<DbHead> = None;
            for Queued { batch, reply, on_behalf, fence_read } in queued {
                if batch.shard == ShardId::HOME
                    && let (Some(first), Some(last)) = (batch.frames.first(), batch.frames.last())
                {
                    debug_assert!(first.version >= last.version || state.begun.range(first.version..last.version).next().is_none());
                }
                if batch.shard == ShardId::HOME
                    && let Some(first) = batch.frames.first()
                    && state.outstanding.get(&ShardId::HOME).is_some_and(|outstanding| {
                        outstanding.range(..first.version).any(|version| !in_group.contains(version))
                    })
                {
                    state.deferred.push(Queued { batch, reply, on_behalf, fence_read });
                    continue;
                }
                let fence_verdict = match &fence {
                    Ok(Some(fence)) if !on_behalf && batch.frames.iter().any(|frame| {
                        rtdb_writer::writer::record_min_commit_ts(&frame.record, &frame.sections).is_some_and(|ts| ts < *fence)
                    }) => Err(stale("The census read fence advanced past the grant's commit time")),
                    Ok(_) => Ok(()),
                    Err(error) => Err(error.clone()),
                };
                let verdict = fence_verdict
                    .and_then(|()| state.admit_fence_enrollment(&batch, fence_read, grouped_fence_edit))
                    .and_then(|()| Self::admit_batch(&state, group_meta.as_ref().unwrap_or(&state.meta), &batch))
                    .and_then(|()| admit_terms(&batch, lower))
                    // The cross-shard records (SHARD-v2 §4): a writer appends only its coordinator's `Xact`.
                    .and_then(|()| if on_behalf {
                        Ok(())
                    } else {
                        batch.frames.iter().try_for_each(|frame| state.xacts.admit(batch.shard, batch.epoch, frame.version, &frame.record))
                    });
                if let Err(error) = verdict {
                    if on_behalf {
                        for frame in &batch.frames {
                            retry |= state.xacts.refused(batch.shard, &frame.record, None);
                        }
                    }
                    // A refusal is definite: nothing of the batch is appended, now or later, so its versions are
                    // holes at once and `last_grant` and completeness (V5) go on past them.
                    let refused: Vec<Version> = batch.frames.iter().map(|frame| frame.version).chain(batch.released.iter().copied()).collect();
                    if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                        for version in &refused {
                            outstanding.remove(version);
                        }
                    }
                    if batch.shard == ShardId::HOME {
                        state.settle_home(refused);
                    resumed = true;
                    }
                    drop(reply.send(Err(error)));
                    continue;
                }
                if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                    for version in &batch.released {
                        outstanding.remove(version);
                    }
                }
                if batch.shard == ShardId::HOME {
                    state.settle_home(batch.released.iter().copied());
                    resumed |= !batch.released.is_empty();
                    for frame in &batch.frames {
                        if let Record::Shard(place @ ShardRecord::Place { .. }) = &frame.record {
                            let meta = group_meta.as_ref().unwrap_or(&state.meta);
                            if let Ok(next) = meta.fold_shard_record(place, frame.version.0) {
                                group_meta = Some(next);
                            }
                        }
                    }
                }
                if batch.frames.is_empty() {
                    drop(reply.send(Ok(None)));
                    continue;
                }
                let index = accepted.len();
                for frame in &batch.frames {
                    frames.push((frame.version, index, frame.record.clone(), frame.sections.clone(), frame.expiries.clone(), frame.guarded.clone(), frame.placed_tables.clone()));
                }
                accepted.push((batch, reply));
                behalf.push(on_behalf);
            }
            // A refused ending is owed again under its participant's epoch then, and goes in the leader's next group
            // rather than waiting for the next landing, release or grant (SHARD-v1 §6.3 step 6).
            if retry {
                self.queue_due(&mut state);
            }
        }
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if frames.is_empty() {
            self.resume_deferred(resumed);
            return;
        }
        frames.sort_by_key(|(version, ..)| *version);
        let first = self.log.next();
        let logged = frames.iter().enumerate().map(|(offset, (version, index, record, sections, expiries, guarded, _))| {
            let at = Lsn(first.0 + offset as u64);
            let (batch, _) = &accepted[*index];
            // Home's own decisions carry their automatic-expiry delta to the append that holds them (SHARD-v2 R69).
            coordinates(batch, *version, at).map(|coordinates| LoggedFrame {
                coordinates, record: record.clone(), sections: sections.clone(), expiries: expiries.clone(), guarded: guarded.clone(),
            })
        }).collect::<Result<Vec<_>>>();
        let appended = match logged {
            Ok(logged) => self.append_versioned(logged).await,
            Err(error) => Err(error),
        };
        let HomeAppended { seal, upper } = match appended {
            Ok(appended) => appended,
            Err(error) => {
                // Nothing of the group is known appended, and any of it may be: every batch learns the outcome is
                // unknown, and each stream goes on above the group's versions so no later frame lands below one.
                let mut lost = false;
                {
                    let mut state = self.lock();
                    // Each stream's head before the group: where home reads a lost ending back from.
                    let before: BTreeMap<ShardId, Version> = accepted.iter()
                        .map(|(batch, _)| (batch.shard, state.streams.get(&batch.shard).copied().unwrap_or(Version(0)))).collect();
                    for (version, index, record, _, _, _, placed_tables) in &frames {
                        let shard = accepted[*index].0.shard;
                        if behalf[*index] {
                            state.xacts.refused(shard, record, before.get(&shard).copied());
                            lost |= matches!(record, Record::Shard(ShardRecord::Copy { .. }));
                        }
                        let last = state.streams.entry(shard).or_insert(*version);
                        *last = (*last).max(*version);
                        state.appended = state.appended.max(*version);
                        if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                            outstanding.remove(version);
                        }
                        if shard == ShardId::HOME {
                            // V6: an armed frame may have landed, so it keeps the gate shut until home reads it back
                            // ([`Home::recover_lost`]); a frame that gates nothing settles at once.
                            if state.armed.contains(version) || placed_tables.is_some() {
                                let after = before.get(&shard).copied().unwrap_or(Version(0));
                                state.lost_globals.insert(*version, LostGlobal { after, placed_tables: placed_tables.clone() });
                                lost = true;
                            }
                            resumed |= state.settle_begun([*version]);
                        }
                    }
                }
                for (_, reply) in accepted {
                    drop(reply.send(Err(error.clone())));
                }
                self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                self.resume_deferred(resumed);
                // A lost ending holds its participant until home learns whether it landed, without waiting for a
                // reseat: once no append runs, home recovers it as a shard writer recovers a lost append.
                if lost
                    && let Some(home) = self.this.upgrade()
                    && let Ok(runtime) = tokio::runtime::Handle::try_current()
                {
                    drop(runtime.spawn(async move { home.recover_lost().await }));
                }
                return;
            }
        };
        let mut bounds: Vec<Option<Bound>> = vec![None; accepted.len()];
        let mut committed_globals = false;
        let mut pushed = false;
        // The `Place` versions each shard of stage 1 adopted in this group, which home records once they are durable
        // (SHARD-v2 R63).
        let mut adopted: Vec<(ShardId, Version)> = Vec::new();
        {
            let mut state = self.lock();
            let armed_before = state.armed.len();
            for (offset, (version, index, record, sections, _, _, placed_tables)) in frames.into_iter().enumerate() {
                let lsn = Lsn(first.0 + offset as u64);
                let shard = accepted[index].0.shard;
                state.appended = state.appended.max(version);
                state.streams.insert(shard, version);
                resumed |= state.passed(shard, version);
                if shard == ShardId::HOME {
                    resumed = true;
                    let armed = state.armed.contains(&version);
                    resumed |= state.settle_home([version]);
                    state.fold_placed_tables(version, placed_tables);
                    committed_globals |= state.fold_home_meta(version, lsn, &record, &sections);
                    let ships = ships_to_shards(&record, &sections);
                    committed_globals |= armed || ships;
                    if ships {
                        state.globals.push(GlobalRecord { version, record: record.clone(), sections: sections.clone() });
                    }
                    // SHARD-v2 A13: a raise is pushed to every shard at once, so an idle shard folds it and acknowledges.
                    pushed |= ships && floor_raised(&sections);
                }
                // A cross-shard record (SHARD-v2 §4) wakes whoever waits on its transaction: a participant's grant on
                // its copy, a gating global on every `Xact` below it.
                if let Record::Shard(ShardRecord::Xact { .. } | ShardRecord::Copy { .. }) = &record {
                    state.xacts.landed(shard, &record);
                    committed_globals = true;
                }
                pushed |= behalf[index];
                if shard != ShardId::HOME && let Record::Shard(ShardRecord::Adopted { place, .. }) = &record {
                    adopted.push((shard, Version(*place)));
                }
                state.forwarded.entry(shard).or_default().push(CommittedFrame { version, lsn, record, sections });
                bounds[index] = Some(Bound { lsn, seal, through: version, upper });
            }
            // A hole of home's below one of its frames that may have held a global record opens the gate too.
            committed_globals |= state.armed.len() != armed_before || state.armed.in_gap();
            // What this group landed may be what an owed frame waited on; the leader drains it with the next group.
            self.queue_due(&mut state);
        }
        if committed_globals {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        if pushed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        for ((_, reply), bound) in accepted.into_iter().zip(bounds) {
            drop(reply.send(Ok(bound)));
        }
        if let Some(home) = self.this.upgrade() {
            for (shard, place) in adopted {
                home.adopted_places_landed(shard, vec![place]);
            }
        }
        self.resume_deferred(resumed);
    })
    }

    /// SL′: a Logkeeper batch is atomic. If the physical append was split, its recovered end
    /// can select a prefix of complete batches. Retry only the suffix, beginning at E + 1.
    async fn append_versioned(&self, mut frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        loop {
            let first = self.log.next();
            let last = Lsn(first.0 + frames.len() as u64 - 1);
            match self.log.append(frames.clone()).await {
                Ok(appended) => return Ok(appended),
                Err(error) => {
                    let Some(recovered) = self.log.recover_append(first).await? else { return Err(error) };
                    if recovered.end >= last {
                        return recovered.appended.ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The recovered append has no seal"));
                    }
                    let landed = recovered.end.0.saturating_add(1).saturating_sub(first.0) as usize;
                    frames.drain(..landed);
                }
            }
        }
    }

    /// Requeues home's deferred submissions once a begun global record they waited on was appended or released; the
    /// leader drains them with the next group.
    fn resume_deferred(&self, resumed: bool) {
        if resumed {
            self.lock().requeue_deferred();
        }
    }

    /// V9 and V1: a batch is appended only while its epochs are current under `meta`, every frame holds a version its
    /// shard was granted and has not written, in version order, and above the last version appended for its stream.
    /// Another stream's versions do not bound it. A batch of an older home epoch is a frame the old home granted: it is
    /// admitted only where it survives the failover (SHARD-v2 §7, `home/failover.rs`).
    fn admit_batch(state: &HomeState, meta: &DbHead, batch: &FrameBatch) -> Result<()> {
        if batch.home_epoch != state.sequencer.home_epoch() {
            return state.admit_granted_before(meta, batch);
        }
        if !Self::current(state, meta, batch.shard, batch.epoch, batch.home_epoch) {
            return Err(stale("The frame's shard epoch or home epoch is no longer current"));
        }
        let outstanding = state.outstanding.get(&batch.shard);
        let mut previous = state.streams.get(&batch.shard).copied();
        for frame in &batch.frames {
            if matches!(&frame.record, Record::Shard(record) if record.is_control_entry()) {
                return Err(stale("A Control record cannot append in a Home batch"));
            }
            if previous.is_some_and(|previous| frame.version <= previous) {
                return Err(stale("The frame's version is not above the last one appended for its stream"));
            }
            previous = Some(frame.version);
            if !outstanding.is_some_and(|outstanding| outstanding.contains(&frame.version)) {
                return Err(stale("The frame's version was not granted to its shard, or was released"));
            }
        }
        Ok(())
    }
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
    /// Attaches fresh gossip after a keyed call leaves the memo. Home's local readers use its live authority.
    pub(crate) fn grant_vector(&self, epoch: WriterEpoch, seen: u64) -> Option<crate::GrantVector> {
        let state = self.lock();
        if state.meta.shard_placement().mark_fold_state().placed_from() == 0 {
            return None;
        }
        let home_epoch = state.sequencer.home_epoch();
        let top = state.sequencer.last();
        let seen = if epoch == home_epoch { seen } else { 0 };
        Some(state.grant_bounds.update(home_epoch, seen, top, state.times.at(top)))
    }

    /// Grants `ask`'s batch ([`OwnerPort::grant`]). For a shard writing its own log (`own`, stage 2) it answers `None`
    /// rather than wait while home owes that shard a frame its own writer appends (§6.8, V7's beacon): the shard's
    /// port appends it and asks again, since a participant's grant may wait on its own ending.
    pub(crate) async fn grant_for(&self, ask: GrantAsk, own: bool) -> Result<Option<Granted>> {
        // R79 §3.1: the tenure opens before its first grant to an owner other than home, and a resumed home's first grant.
        self.open_tenure(ask.shard != ShardId::HOME).await?;
        let fallback = ask.asks.iter().map(|ask| ask.floor).max().unwrap_or(Timestamp::MIN);
        let (witnessed_lo, witnessed) = self.log.commit_window(fallback).await?;
        let requests = ask.asks.iter().map(|ask| GrantRequest {
            floor: if ask.floor == Timestamp::MIN { witnessed } else { ask.floor },
            time: ask.time, window: ask.window, slots: Slots::One,
        }).collect::<Vec<_>>();
        let mut committed = self.globals_committed.subscribe();
        loop {
            let kick = 'step: {
                let mut state = self.lock();
                if !Self::current(&state, &state.meta, ask.shard, ask.epoch, ask.home_epoch) {
                    return Err(stale("The grant's shard epoch or home epoch is no longer current"));
                }
                state.globals_applied.insert(ask.shard, ask.globals_through);
                if let Some(frames) = state.forwarded.get_mut(&ask.shard) {
                    frames.retain(|frame| frame.version > ask.applied_through);
                }
                if own && Self::owes_frames(&state, ask.shard) {
                    return Ok(None);
                }
                // SHARD-v2 R60 A1, L1: no client commit, home's own included, while a restore or a declared loss pauses writes.
                state.check_not_restoring()?;
                // SHARD-v2 §7 step 4: a resumed home grants nothing until every shard registered its epoch or was failed over.
                if state.registry.holds() {
                    break 'step false;
                }
                let gate = if ask.shard == ShardId::HOME {
                    GlobalGate::Owner
                } else {
                    GlobalGate::Shard { uncommitted: state.armed.oldest_for(ask.shard) }
                };
                // V6′: home's global asks wait for a gate window to open; a grant to another shard waits on the
                // uncommitted globals that concern it.
                let windowed = ask.shard == ShardId::HOME && ask.asks.iter().any(|ask| ask.global) && !state.window_may_open();
                // SHARD-v2 §4 X1, X4: a participant takes no version above an open transaction until it acknowledged
                // the hold and its copy landed, which folds below every later decision of its; the wait kicks the
                // copies the transaction owes.
                let held = state.xacts.holds(ask.shard);
                if !held && !windowed && !state.armed.gates(ask.shard) {
                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };
                    let grants = match self.take(&mut state, seat, gate, &requests, true, &[]) {
                        Ok(grants) => grants,
                        // V7: the lease is being renewed; its landing wakes the wait below.
                        Err(error) if own::is_lease_due(&error) => break 'step false,
                        Err(error) => return Err(error),
                    };
                    if ask.shard == ShardId::HOME {
                        for (grant, ask) in grants.iter().zip(&ask.asks) {
                            if ask.global {
                                // A global write's effects take hold when it commits: the gate stays shut through its version.
                                state.armed.insert(grant.version, Reach::Visible);
                            }
                        }
                    }
                    let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                    // A global record stays until every placed shard other than home has applied it; with none,
                    // nothing is left to ship it to.
                    let oldest = state.meta.shard_placement().shards()
                        .map(|shard| state.globals_applied.get(&shard).copied().unwrap_or(Version(0)))
                        .min().unwrap_or(state.appended);
                    state.globals.retain(|global| global.version > oldest);
                    let commit_ts = witnessed.max(state.commit_ts);
                    state.commit_ts = commit_ts;
                    let grants = grants.into_iter().map(|grant| ShardGrant {
                        version: grant.version, terminal: grant.terminal, time: grant.time, fit: grant.fit,
                        commit_ts, witnessed_lo, shard: grant.shard, epoch: grant.epoch, home_epoch: grant.home_epoch,
                        fence_enrollment: state.fences.grant(),
                    }).collect();
                    let stream = pushed_frames(&state, ask.shard, ask.applied_through);
                    return Ok(Some(Granted { grants, globals, stream, erased_through: state.erased_through, vector: None }));
                }
                let kick = held && self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true);
                // Stage 2: the wait may have made a frame due that only this shard's own writer appends.
                if !kick && own && Self::owes_frames(&state, ask.shard) {
                    return Ok(None);
                }
                kick
            };
            if kick {
                self.lead().await;
                continue;
            }
            // V6: wait for the gate's global records to commit or be released; X4: for the transaction's copy to land.
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a grant waited on a global record"));
            }
        }
    }

    /// Grants a cross-shard transaction `(v, v + 1)` and opens it at `v` ([`ShardPort::grant_xact`], SHARD-v2 §4 X1):
    /// each predicted participant is held until it acknowledges, and anything it is granted above `v` waits for its
    /// copy. `own` as for [`Home::grant_for`].
    pub(crate) async fn grant_xact_for(&self, ask: XactAsk, own: bool) -> Result<Option<Granted>> {
        // R79 §3.1: a cross-shard transaction names owners other than home, so the tenure opens before it.
        self.open_tenure(true).await?;
        let fallback = ask.joined.iter().map(|joined| joined.floor).chain([ask.ask.floor]).max().unwrap_or(ask.ask.floor);
        let (witnessed_lo, witnessed) = self.log.commit_window(fallback).await?;
        let floored = |floor: Timestamp| if floor == Timestamp::MIN { witnessed } else { floor };
        // SHARD-v2 R56: the writes queued ahead of the transaction at its coordinator share its append, so home grants them
        // first and the framed `(v, v + 1)` after in one grant: their versions are contiguous with `v`, which no other
        // shard's grant interleaves, so no wait of a lower version ever depends on a higher one.
        let request: Vec<GrantRequest> = ask.joined.iter().map(|joined| GrantRequest {
            floor: floored(joined.floor), time: joined.time, window: joined.window, slots: Slots::One,
        }).chain([GrantRequest { floor: floored(ask.ask.floor), time: ask.ask.time, window: ask.ask.window, slots: Slots::Framed }]).collect();
        let mut committed = self.globals_committed.subscribe();
        loop {
            let (granted, kick) = 'step: {
                let mut state = self.lock();
                if !Self::current(&state, &state.meta, ask.shard, ask.epoch, ask.home_epoch) {
                    return Err(stale("The grant's shard epoch or home epoch is no longer current"));
                }
                let turn = match ask.span {
                    Some(grant) => {
                        if state.xacts.undecided_through(self.resumed_through) || state.xacts.has_span(grant) {
                            return Err(span::busy());
                        }
                        if state.armed.places_pending() ||
                            !span::owners(state.meta.shard_placement()).all(|owner| ask.participants.contains(&owner))
                        {
                            return Err(stale("The SPAN participants do not cover the current owners"));
                        }
                        Some(self.spans.get(grant)?)
                    }
                    None => None,
                };
                let home_epoch = state.sequencer.home_epoch();
                for &participant in &ask.participants {
                    let placed = participant == ShardId::HOME || state.meta.shard_placement().epoch(participant).is_some();
                    if !placed {
                        return Err(stale("A participant of the cross-shard transaction is not a placed shard"));
                    }
                }
                state.globals_applied.insert(ask.shard, ask.globals_through);
                if let Some(frames) = state.forwarded.get_mut(&ask.shard) {
                    frames.retain(|frame| frame.version > ask.applied_through);
                }
                if own && Self::owes_frames(&state, ask.shard) {
                    return Ok(None);
                }
                // SHARD-v2 R60 A1, L1: as in `grant_for`.
                state.check_not_restoring()?;
                // SHARD-v2 §7 step 4: as in `grant_for`.
                if state.registry.holds() {
                    break 'step (None, false);
                }
                // SHARD-v2 §5.1 K5: a scoped erase is granted once no `Place` is pending, holding every owner of its family's
                // places and anchors at home's placement map: a coordinator whose map missed one is refused, catches up and
                // asks again.
                if let Some(scoped) = &ask.scoped {
                    if state.armed.places_pending() {
                        break 'step (None, false);
                    }
                    if !scoped_owners(state.meta.shard_placement(), scoped).is_subset(&ask.participants) {
                        return Err(stale("A scoped erase's participants miss an owner of its family or its anchors"));
                    }
                }
                // SHARD-v2 R60 §1 F1: the transaction's versions name every participant, each held within its issued bound.
                let participants: Vec<ShardId> = ask.participants.iter().copied().collect();
                let gate = if ask.shard == ShardId::HOME {
                    GlobalGate::Owner
                } else {
                    GlobalGate::Shard { uncommitted: state.armed.oldest_for(ask.shard) }
                };
                let held = state.xacts.holds(ask.shard);
                if !held && !state.armed.gates(ask.shard) {
                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };
                    let taken = match self.take(&mut state, seat, gate, &request, true, &participants) {
                        Ok(grants) => grants,
                        // V7: the lease is being renewed; its landing wakes the wait below.
                        Err(error) if own::is_lease_due(&error) => break 'step (None, false),
                        Err(error) => return Err(error),
                    };
                    let grant = *taken.last().expect("a grant answers every ask");
                    // `v` is a version of the coordinator's stream alone: a participant takes a fresh version for its
                    // copy (X4), within the lease then, so the participants' streams hold nothing at `v`.
                    //
                    // A participant whose appender is home itself (stage 1) holds from the opening; a shard writing
                    // its own log acknowledges when its port delivers the hold ([`Home::ack_holds`]).
                    let acked: BTreeSet<ShardId> = ask.participants.iter().copied()
                        .filter(|participant| state.meta.shard_placement().stream_of(*participant).is_none()).collect();
                    let opened = match &ask.scoped {
                        Some(scoped) => state.xacts.open_scoped(
                            grant.version, ask.transaction, ask.shard, ask.epoch, ask.participants.clone(), acked, scoped.scope.clone(),
                        ),
                        None => state.xacts.open(grant.version, ask.transaction, ask.shard, ask.epoch, ask.participants.clone(), acked),
                    };
                    if let Err(error) = opened {
                        if let Some(outstanding) = state.outstanding.get_mut(&ask.shard) {
                            for taken in &taken {
                                outstanding.remove(&taken.version);
                                if let Some(terminal) = taken.terminal {
                                    outstanding.remove(&terminal);
                                }
                            }
                        }
                        return Err(error);
                    }
                    for &participant in &ask.participants {
                        state.grant_bounds.note(participant, grant.version);
                    }
                    if let Some(turn) = turn {
                        state.xacts.hold_span(grant.version, turn);
                    }
                    let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                    let stream = pushed_frames(&state, ask.shard, ask.applied_through);
                    let lead = self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true);
                    let commit_ts = witnessed.max(state.commit_ts);
                    state.commit_ts = commit_ts;
                    let granted = Granted {
                        grants: taken.iter().map(|grant| ShardGrant {
                            version: grant.version, terminal: grant.terminal, time: grant.time, fit: grant.fit,
                            commit_ts, witnessed_lo, shard: grant.shard, epoch: grant.epoch, home_epoch,
                            fence_enrollment: state.fences.grant(),
                        }).collect(),
                        globals, stream, erased_through: state.erased_through, vector: None,
                    };
                    (Some(granted), lead)
                } else {
                    let kick = held && self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true);
                    // Stage 2: the wait may have made a frame due that only this shard's own writer appends.
                    if !kick && own && Self::owes_frames(&state, ask.shard) {
                        return Ok(None);
                    }
                    (None, kick)
                }
            };
            if kick {
                self.lead().await;
            }
            if let Some(granted) = granted {
                // SHARD-v2 §5.1 K5: a scoped erase's `ScopedGrant` is durable before any hold is sent or the grant answered.
                // One that cannot be made durable voids the transaction: no participant takes it, and the coordinator's
                // versions are holes.
                if let Some(scoped) = &ask.scoped {
                    let v = granted.grants.last().map_or(Version(0), |grant| grant.version);
                    let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while it granted a scoped erase"))?;
                    if let Err(error) = home.write_scoped_grant(v, ask.shard, &ask.participants, &scoped.scope).await {
                        home.lock().xacts.void(v);
                        let versions: Vec<Version> = granted.grants.iter().flat_map(|grant| std::iter::once(grant.version).chain(grant.terminal)).collect();
                        home.release(ask.shard, &versions);
                        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                        return Err(stale(&format!("The scoped grant was not made durable: {}", error.code.name)));
                    }
                }
                // X1: each participant that writes its own log is sent its hold; its lane delivers it at once.
                self.pushed.send_modify(|count| *count = count.wrapping_add(1));
                return Ok(Some(granted));
            }
            if kick {
                continue;
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a cross-shard grant waited"));
            }
        }
    }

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
    pub(crate) fn ack_holds(&self, shard: ShardId) -> bool {
        let acked = {
            let mut state = self.lock();
            let holds = Self::deliverable_holds(&state, shard);
            holds.into_iter().fold(false, |acked, v| state.xacts.ack(shard, v) | acked)
        };
        if acked {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        acked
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

    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        self.log.stage_erased_reactions(shard, erased).await
    }

    async fn stage_automatic_expiries(&self, edits: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>) -> Result<()> {
        self.log.stage_automatic_expiries(edits).await
    }

    async fn fired_automatic_expiries(&self, through: i64, limit: std::num::NonZeroUsize) -> Result<Vec<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>> {
        self.log.fired_automatic_expiries(through, limit).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<i64>> { self.log.next_automatic_expiry().await }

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
        let globals = state.globals.iter().filter(|global| global.version > globals_after).cloned().collect();
        Ok(Forwarded { frames, globals })
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        let state = self.lock();
        if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {
            return Err(stale("The read's shard epoch or home epoch is no longer current"));
        }
        Ok(StreamRound { head: state.streams.get(&shard).copied() })
    }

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
        home.reserve(ask.conflict, ask.requirement, ask.now, ask.deadline).await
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
            let epoch = home.fence(shard, None).await?;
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
    async fn adopt_slots(&self, moved: &crate::MovedPlaces, slots: crate::DeadlineSlots) -> Result<()> {
        self.log.adopt_slots(moved, slots).await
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

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> {
        self.grant_xact_for(ask, false).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant through home's log answers every ask"))
    }

    async fn xact_ready(&self, v: Version) -> Result<()> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            if let Some(ready) = self.lock().xacts.ready(v) {
                return ready;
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
        Ok(self.take_read_lease_at(shards, at, std::time::Instant::now()))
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
    use rtdb_format::log_record::{Record, shard::ShardId};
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
