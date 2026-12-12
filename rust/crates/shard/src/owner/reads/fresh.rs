//! Fresh reads at N > 1 (SHARD-v1 §4, V5, CONVERGENCE R2.2 O-M1, E-FD1, O-B1).
//!
//! - **Completeness (V5').** Shard s is complete through `v` iff its stream holds a frame at or above `min(last_grant, v)`,
//!   or is fenced past it (SHARD-v2 §3). Here, in the process that runs home, the stream case is local to the shard and
//!   the grant case is one query to home's own accounting ([`ShardPort::completeness`]), which is what its Marks list; a
//!   reader that sees only logs takes the same from the Marks themselves (`marks.rs`).
//! - **One shard.** A fresh read applies the one reader rule to the shard's stream (home's [`OwnerPort::stream_round`],
//!   which only a current `(shard, epoch)` passes), then waits until every grant the shard requested before the read
//!   is committed or voided ([`ShardProgress`]). It answers at the shard's head, or at `max(head, basis)` once the shard
//!   is complete through the client's basis.
//! - **Several shards.** Each touched shard answers as above; `v_r` is the highest of their heads, and the read waits
//!   until every touched shard is complete through `v_r`. No sequencer hop names `v_r`.
//!
//! At N = 1 a read touches one shard, home, whose grants are the database writer's own reservations: nothing waits.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::{Duration, Instant}};

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement};
use rtdb_value::{coord::WriterEpoch, timestamp::Timestamp};
use rtdb_value::{error::{Anomaly, Result}, coord::Version, id::Place};
use tokio::sync::watch;

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_typed::submit::global_changes::{Cursor, Page};

use crate::ShardPort;
use crate::owner::monitor::retention::{OwnerRetention, OwnerRetentionEpoch};
use self::monitor::{AppliedHead, ShardProgress};

#[path = "../../multi/reads/reader_lease.rs"]
mod reader_lease;
#[path = "../../multi/failover/registration.rs"]
mod registration;

pub use registration::HomeRegistration;
use rtdb_writer::read_pins::ReadPin;

/// The code of the refusal of a fresh read whose shard was not complete through the read's version within the read's
/// patience: a shard whose writer died stays incomplete until home fences its epoch (V9).
pub const SHARD_INCOMPLETE: &str = "rtdb.shard/incomplete";
/// The code of the refusal of a fresh read on a shard whose writer did not apply every frame its stream held at the
/// read within the read's patience.
pub const SHARD_FRESH_BEHIND: &str = "rtdb.shard/fresh-behind";

/// How long a fresh read waits for completeness by default: about one detection interval of a dead shard (§4).
pub const READ_PATIENCE: Duration = Duration::from_secs(10);

/// The first and the longest pause between two completeness queries.
const FIRST_PAUSE: Duration = Duration::from_millis(1);
const LONGEST_PAUSE: Duration = Duration::from_millis(50);

// Keep the monitor at the source path bound by the fresh-read and retention shells.
pub(crate) mod monitor {
    //! Published heads, adoption, grant settlement and retention pins.

    use std::{collections::BTreeSet, sync::{Arc, atomic::{AtomicU64, Ordering}}};

    use rtdb_fold_persisted::head::HeadState;
    use rtdb_value::{coord::{Version, WriterEpoch}, error::Result, timestamp::Timestamp};
    use rtdb_writer::read_pins::{ReadPin, ReadPins};
    use tokio::sync::watch;

    use crate::owner::monitor::retention::{OwnerRetention, OwnerRetentionEpoch};
    use super::require_retained;

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    struct Progress {
        /// The highest version the writer's state has applied: its acknowledged head.
        applied: Version,
        /// The versions of the `Place` records this shard's writer folded that gave it cells another shard owned, whose `Adopted`
        /// it has not yet appended (SHARD-v2 R57 §3.1): until it does, the partials of those cells are not yet the shard's, and a
        /// read of a place it owns waits.
        handoffs: BTreeSet<Version>,
        /// A checkpoint can persist a closing Place and its side state before it contains the durable adoption.
        flushed_handoffs: BTreeSet<Version>,
        /// The number of grant requests issued so far; each request is numbered by the count before it.
        issued: u64,
        /// The requests issued and not yet settled: committed, released, refused or voided.
        unsettled: BTreeSet<u64>,
        /// The `Place` versions whose `Adopted` the shard's durable stream holds (SHARD-v2 R63): a place a `Place` gave this
        /// shard is served, and its deadline slots answered, only once its `Place` is among them.
        adopted: BTreeSet<Version>,
        /// The frontier of the newest root of the shard's own that home lists: a `Place` below it was adopted before that root
        /// was written, whatever the tail above it still holds.
        rooted: Version,
    }

    /// One immutable publication couples the folded state to the stream version it covers.
    #[derive(Clone, Debug)]
    pub(crate) struct AppliedHead {
        pub(super) through: Version,
        pub(crate) head: HeadState,
    }

    /// A shard writer's progress as its fresh reads see it (a Monitor Object): its acknowledged head, the state it applied
    /// there, the grant requests it has in flight, and the epoch it writes under. The writer updates it; any number of
    /// readers wait on it.
    #[derive(Debug)]
    pub struct ShardProgress {
        progress: watch::Sender<Progress>,
        /// The state the writer last applied, which the serving layer reads a fresh read from (SHARD-v1 §4).
        pub(super) published: watch::Sender<Option<AppliedHead>>,
        /// The `(shard, epoch)` epoch the writer holds now: a self-recovery fence moves it, and every reader of the writer
        /// applies the one reader rule under it from then on (V9).
        epoch: AtomicU64,
        /// The versions pinned readers hold, with how many hold each: the retention floor of this shard's database
        /// ([`ReadPin`]).
        pins: Arc<ReadPins>,
        /// Serialises local pin admission with a trim and remembers the lowest cut still eligible for a pin.
        pub(super) trim_floor: tokio::sync::Mutex<OwnerRetention>,
        /// Whether the shard's writer runs on another node, or the progress is a follower's: its state is read through its database
        /// ([`crate::RemotePeers`]), and no trim or compaction of that database reads [`ShardProgress::pin`]. A cut over it holds its
        /// retention as a read lease at home instead ([`crate::ReadLease`], SHARD-v2 ix-interface 2).
        remote: bool,
    }

    impl ShardProgress {
        pub fn new(applied: Version, epoch: u64) -> Arc<Self> {
            Self::with_location(applied, epoch, false)
        }

        /// The progress of a shard whose writer runs elsewhere, as a coordinator or follower reads it ([`ShardProgress::is_remote`]).
        pub fn remote(applied: Version, epoch: u64) -> Arc<Self> {
            Self::with_location(applied, epoch, true)
        }

        fn with_location(applied: Version, epoch: u64, remote: bool) -> Arc<Self> {
            let pins = Arc::new(ReadPins::default());
            let retention_epoch = OwnerRetentionEpoch { placement: epoch, installed: WriterEpoch(0) };
            let trim_floor = tokio::sync::Mutex::new(OwnerRetention::new(retention_epoch, Arc::clone(&pins), Version(0)));
            Arc::new(Self {
                progress: watch::channel(Progress { applied, ..Progress::default() }).0, published: watch::channel(None).0,
                epoch: AtomicU64::new(epoch), pins, trim_floor, remote,
            })
        }

        /// Whether the shard's database is trimmed and compacted by a writer this reader shares no memory with.
        pub fn is_remote(&self) -> bool { self.remote }

        /// Holds retention at `at` on this shard until the returned pin drops: its log and files are neither trimmed nor
        /// flushed away while any pin is held ([`ShardProgress::pinned_floor`]), and the shard's history floor stays at or
        /// below the pinned version's system time ([`ShardProgress::pinned_floor_time`]).
        pub async fn pin(self: &Arc<Self>, at: Version) -> Result<ReadPin> {
            let floor = self.trim_floor.lock().await;
            require_retained(at, floor.retained())?;
            let time = self.published.borrow().as_ref().map(|applied| applied.head.meta.head())
                .filter(|cut| cut.basis.position() <= at.0).map_or(Timestamp::MIN, |cut| cut.system_time);
            Ok(self.pins.pin(at, time))
        }

        /// The lowest version a pinned reader holds on this shard, `None` while none does: what the shard's trim and
        /// flush consult before dropping anything a two-phase read may still read.
        pub fn pinned_floor(&self) -> Option<Version> { self.pins.floor() }

        /// The lowest system time a pinned reader holds on this shard, `None` while none does: the bound the shard's history
        /// floor (`reader_lease_floor`) and compaction horizon stay at or below.
        pub fn pinned_floor_time(&self) -> Option<Timestamp> { self.pins.floor_time() }

        /// The epoch the writer holds now.
        pub fn epoch(&self) -> u64 { self.epoch.load(Ordering::Acquire) }

        /// Records that the writer holds `epoch` from now on: the epoch a fence of its own stream gave it.
        pub fn hold_epoch(&self, epoch: u64) { self.epoch.store(epoch, Ordering::Release); }

        /// The writer's acknowledged head.
        pub fn applied(&self) -> Version { self.progress.borrow().applied }

        /// Publishes `head`, the state the writer applied through `applied`, before the head moves: a read that sees the
        /// head at `applied` finds a state holding every frame at or below it.
        pub fn publish(&self, head: &HeadState, applied: Version) {
            self.published.send_replace(Some(AppliedHead { through: applied, head: head.clone() }));
            self.progress.send_if_modified(|progress| {
                let moved = applied > progress.applied;
                progress.applied = progress.applied.max(applied);
                moved
            });
        }

        /// The state the writer last published, `None` before its first.
        pub fn head(&self) -> Option<HeadState> { self.published.borrow().as_ref().map(|state| state.head.clone()) }

        /// Records that the shard's durable stream holds the `Adopted` of the `Place` at `place` (SHARD-v2 R63).
        pub fn note_adopted(&self, place: Version) {
            self.progress.send_if_modified(|progress| {
                let removed = progress.flushed_handoffs.remove(&place);
                progress.adopted.insert(place) || removed
            });
        }

        /// Records the frontier of the newest root of the shard's own that home lists: every `Place` below it was adopted.
        pub fn note_rooted(&self, frontier: Version) {
            self.progress.send_if_modified(|progress| {
                let moved = frontier > progress.rooted;
                progress.rooted = progress.rooted.max(frontier);
                moved
            });
        }

        /// Whether the shard has adopted the `Place` at `place`: its `Adopted` is in the durable stream, or a root of the shard's
        /// own above it is listed (the one rule a start's adoption judges, `adopt_received`).
        pub fn adopted(&self, place: Version) -> bool {
            let progress = self.progress.borrow();
            progress.adopted.contains(&place) || (!progress.flushed_handoffs.contains(&place) && progress.rooted > place)
        }

        /// Waits until the writer's acknowledged head moves above `seen`.
        pub async fn applied_after(&self, seen: Version) {
            let mut progress = self.progress.subscribe();
            // The sender lives as long as `self`, so the wait ends only once the predicate holds.
            drop(progress.wait_for(|progress| progress.applied > seen).await);
        }

        /// Waits until the writer's acknowledged head reaches `through`.
        pub async fn applied_through_at_least(&self, through: Version) {
            let mut progress = self.progress.subscribe();
            // The sender lives as long as `self`, so the wait ends only once the predicate holds.
            drop(progress.wait_for(|progress| progress.applied >= through).await);
        }

        /// Records that the writer's state applied through `applied`.
        pub fn applied_through(&self, applied: Version) {
            self.progress.send_if_modified(|progress| {
                let moved = applied > progress.applied;
                progress.applied = progress.applied.max(applied);
                moved
            });
        }

        /// Records that the `Place` at `place` gave this shard cells another shard owned, and its `Adopted` is not appended yet.
        pub fn handoff_pending(&self, place: Version) {
            self.progress.send_modify(|progress| { progress.handoffs.insert(place); });
        }

        pub(crate) fn flushed_handoff_pending(&self, place: Version) {
            self.progress.send_modify(|progress| {
                progress.handoffs.insert(place);
                progress.flushed_handoffs.insert(place);
            });
        }

        /// Waits until no handoff at or below `through` is pending: every partial a `Place` at or below the cut moved here is held.
        pub async fn adopted_through(&self, through: Version) {
            let mut progress = self.progress.subscribe();
            // The sender lives as long as `self`, so the wait ends only once the predicate holds.
            drop(progress.wait_for(|progress| progress.handoffs.iter().all(|place| {
                *place > through || progress.adopted.contains(place)
                    || (!progress.flushed_handoffs.contains(place) && progress.rooted > *place)
            })).await);
        }

        /// Records a grant request about to be sent, before it leaves the writer, so a read that begins while it is on the
        /// wire waits for it. The request settles when the returned guard drops.
        pub fn request(self: &Arc<Self>) -> GrantRequested {
            let mut ticket = 0;
            self.progress.send_modify(|progress| {
                ticket = progress.issued;
                progress.issued += 1;
                progress.unsettled.insert(ticket);
            });
            GrantRequested { progress: Arc::clone(self), ticket }
        }

        /// The number of grant requests issued so far: a read waits for every one below it.
        pub fn issued(&self) -> u64 { self.progress.borrow().issued }

        /// Waits until every grant request numbered below `issued` has settled.
        pub async fn settled(&self, issued: u64) {
            let mut progress = self.progress.subscribe();
            // The sender lives as long as `self`, so the wait ends only once the predicate holds.
            drop(progress.wait_for(|progress| progress.unsettled.first().is_none_or(|first| *first >= issued)).await);
        }
    }

    /// A grant request in flight: it settles when this guard drops, after the writer acknowledged, released or withdrew
    /// what the grant decided.
    #[must_use]
    #[derive(Debug)]
    pub struct GrantRequested {
        progress: Arc<ShardProgress>,
        ticket: u64,
    }

    impl Drop for GrantRequested {
        fn drop(&mut self) {
            let ticket = self.ticket;
            self.progress.progress.send_modify(|progress| { progress.unsettled.remove(&ticket); });
        }
    }
}

/// The read side of one shard writer: what a fresh read on its places needs, cheap to clone and usable while the
/// writer runs a batch. It reads the writer's epoch from the writer's progress at each read, so a reader taken before
/// the writer fenced its own stream reads under the fence's epoch, never under the fenced one (V9).
#[derive(Clone)]
pub struct ShardReader {
    shard: ShardId,
    home_epoch: WriterEpoch,
    port: Arc<dyn ShardPort>,
    progress: Arc<ShardProgress>,
    patience: Duration,
}

impl ShardReader {
    pub fn new(shard: ShardId, home_epoch: WriterEpoch, port: Arc<dyn ShardPort>, progress: Arc<ShardProgress>) -> Self {
        Self { shard, home_epoch, port, progress, patience: READ_PATIENCE }
    }

    /// This reader, waiting at most `patience` for completeness before refusing [`SHARD_INCOMPLETE`].
    pub fn with_patience(self, patience: Duration) -> Self { Self { patience, ..self } }

    pub fn shard(&self) -> ShardId { self.shard }

    /// The epoch the shard's writer holds now, which this reader's next round names.
    pub fn epoch(&self) -> u64 { self.progress.epoch() }

    /// The writer's acknowledged head: the last version of its stream its state applied.
    pub fn applied(&self) -> Version { self.progress.applied() }

    /// Whether the shard this reader reads has adopted the `Place` at `place` ([`ShardProgress::adopted`]).
    pub fn adopted(&self, place: Version) -> bool { self.progress.adopted(place) }

    /// Holds this shard's retention at `at` until the pin drops ([`ShardProgress::pin`]).
    pub async fn pin(&self, at: Version) -> Result<ReadPin> { self.progress.pin(at).await }

    /// Holds local pin admission closed across the owner trim.
    pub(crate) async fn lock_trim(&self) -> tokio::sync::MutexGuard<'_, OwnerRetention> {
        self.progress.trim_floor.lock().await
    }

    pub(crate) async fn install_retention(&self, retained: Version, installed: Option<WriterEpoch>) {
        let mut retention = self.lock_trim().await;
        match installed {
            Some(installed) => {
                let epoch = OwnerRetentionEpoch { placement: self.epoch(), installed };
                retention.install(epoch, retained, Instant::now());
            }
            None => retention.advance_retained(retained),
        }
    }

    /// Whether this reader reads a shard that runs on another node, or a follower of it ([`ShardProgress::is_remote`]).
    pub fn is_remote(&self) -> bool { self.progress.is_remote() }

    /// The port this reader reaches home by: what a follower with no writer of its own takes a read lease through.
    pub fn port(&self) -> Arc<dyn ShardPort> { Arc::clone(&self.port) }

    /// The system time of the version line at `cut`, as home answers it through this reader's port ([`OwnerPort::cut_time`]).
    pub async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { self.port.cut_time(cut).await }

    /// A cut of the version line home certifies under its current tenure, through this reader's port ([`ShardPort::certify_cut`]).
    pub async fn certify_cut(&self) -> Result<Version> { self.port.certify_cut().await }

    /// The lowest system time a pinned reader holds on this shard ([`ShardProgress::pinned_floor_time`]).
    pub fn pinned_floor_time(&self) -> Option<Timestamp> { self.progress.pinned_floor_time() }

    /// Whether any reader holds this shard's retention: its trim waits while one does.
    pub fn pinned(&self) -> bool { self.progress.pinned_floor().is_some() }

    /// The lowest version a pinned reader holds on this shard, `None` while none does ([`ShardProgress::pinned_floor`]):
    /// the cut a history floor raise is clamped to on this shard (SHARD-v2 A21, one version line).
    pub fn pinned_floor(&self) -> Option<Version> { self.progress.pinned_floor() }

    /// The history floor this shard's writer has folded, `None` before any raise: the raise's position on home's version
    /// line and the time of its batch. A shard folds a raise before it is granted above it (A13), so a read of its
    /// published state refuses a cut below it from the record on.
    pub fn raised_floor(&self) -> Option<rtdb_fold_persisted::history::RaisedFloor> {
        self.progress.head().and_then(|head| head.meta.raised_floor())
    }

    /// Refuses [`rtdb_writer::errors::CUT_RETIRED`] a read of this shard's published state at `at` below the floor it folded
    /// ([`ShardReader::raised_floor`]): the check of a read that goes to one shard's reader and holds no [`ShardReads`].
    pub fn require_not_retired(&self, at: Version) -> Result<()> { retired_below(self.raised_floor(), at) }

    /// Asks home for a durable Mark at or above `through` (SHARD-v2 §3, on demand): what a feed or follower that sees
    /// only logs waits for before it proves this shard complete through `through`. Returns the `w` of the newest durable
    /// Mark.
    pub async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.port.mark(through, principal).await }

    /// Waits until the writer applies a version above `seen`: what wakes a change feed's long poll on this shard's
    /// progress (SHARD-v1 §4).
    pub async fn applied_after(&self, seen: Version) { self.progress.applied_after(seen).await }

    /// The state the shard's writer last published. Once [`ShardReader::fresh`] or [`ShardReader::await_complete`]
    /// answered a version, it holds every frame of the shard's stream at or below that version.
    pub fn head(&self) -> Option<HeadState> { self.progress.head() }

    /// Projects named globals from a fresh publication of Home's own durable stream.
    pub async fn named_global_changes(
        &self, keys: &BTreeSet<Vec<u8>>, floor: Version, after: Option<Cursor>,
    ) -> Result<Page> {
        if self.shard != ShardId::HOME || self.is_remote() {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "Named global changes require the serving Home"));
        }
        self.port.confirm_home_read().await?;
        let certified = self.fresh(None).await?;
        let applied = self.progress.published.borrow().clone().filter(|state| state.through >= certified)
            .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_FRESH_BEHIND, "Home has not published its confirmed fold"))?;
        let meta = &applied.head.meta;
        let floor = floor.max(meta.inherited_birth_version().unwrap_or_default())
            .max(Version(meta.raised_floor().map_or(0, |raised| raised.position)));
        meta.named_global_changes_through(keys, floor, after, applied.through)
    }

    /// Wakes home's fence opener when a first fence mutation reaches the durable head.
    pub(crate) fn published_heads(&self) -> watch::Receiver<Option<AppliedHead>> {
        self.progress.published.subscribe()
    }

    /// Waits, for no longer than the reader's patience, until every handoff at or below `through` that gave this shard cells has
    /// been adopted (SHARD-v2 R57 §3.1): a read at a cut between a `Place` and its `Adopted` would sum a receiver that does not
    /// yet hold the partials the giver moved. A wait that runs out refuses [`SHARD_INCOMPLETE`]'s code, retryably, and never
    /// blocks indefinitely (the X9 liveness rule). A shard on another node is judged through its own database and is not waited on here.
    pub async fn await_adopted(&self, through: Version) -> Result<()> {
        if self.progress.is_remote() {
            return Ok(());
        }
        match tokio::time::timeout(self.patience, self.progress.adopted_through(through)).await {
            Ok(()) => Ok(()),
            Err(_) => Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "A shard has not adopted the partials a handoff moved to it by the read's version")
                .with_context("shard", self.shard.0.into())
                .with_context("version", through.0.into())),
        }
    }

    /// V5: whether the shard is complete through `through`. The stream case is answered from the writer's own head;
    /// the grant case is one query to the sequencer.
    pub async fn complete(&self, through: Version) -> Result<bool> {
        // The writer's head is its stream's last applied frame, and the stream is version-monotone (V1).
        if self.progress.applied() >= through {
            return Ok(true);
        }
        self.port.completeness_at_head(self.shard, through, self.progress.applied()).await
    }

    /// Waits until the shard is complete through `through` and its writer has applied every frame of its stream at or
    /// below it, or refuses [`SHARD_INCOMPLETE`] after the reader's patience.
    pub async fn await_complete(&self, through: Version) -> Result<()> {
        let poll = async {
            let mut pause = FIRST_PAUSE;
            while !self.complete(through).await? {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            // A frame home appended on the shard's behalf at or below `through`, a participant's copy of a cross-shard
            // decision (SHARD-v2 §4 X4, X5), is in its stream once it is complete, and its writer folds it as it next catches up.
            let stream = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?.head;
            if let Some(stream) = stream {
                self.progress.applied_through_at_least(stream.min(through)).await;
            }
            Ok::<(), Anomaly>(())
        };
        let Ok(polled) = tokio::time::timeout(self.patience, poll).await else {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "A shard was not complete through the read's version in time")
                .with_context("shard", self.shard.0.into())
                .with_context("version", through.0.into()));
        };
        polled?;
        // Every frame of the stream at or below `through` was granted before completeness held, so its request was
        // issued before now: once those settle, the writer's head covers each one.
        self.progress.settled(self.progress.issued()).await;
        Ok(())
    }

    /// A fresh read on this one shard (SHARD-v1 §4): the version it answers at.
    ///
    /// Applies the one reader rule to the shard's stream, refusing `Stale` once the writer's `(shard, epoch)` or home
    /// epoch is no longer current, then waits until every grant the shard requested before the read is committed or
    /// voided (O-M1), until its writer applied every frame the round saw in its stream, and until no cross-shard
    /// transaction is open at or below the head it answers at (SHARD-v2 §4 X5: a read on a participant at or above `v`
    /// waits for the decision, and its copy lands in the stream, which its writer folds as it next catches up). The
    /// wait is the conservative form of X10: the read takes the decision from the participant's own stream. A shard not caught up within the reader's patience is refused
    /// [`SHARD_FRESH_BEHIND`]. It answers at the shard's head, or at `basis` once the shard is complete through it when
    /// the client's basis lies above the head.
    ///
    pub async fn fresh(&self, basis: Option<Version>) -> Result<Version> {
        let round = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?;
        // Counted after the round, so it covers every request sent before the read began and every frame the round saw.
        self.progress.settled(self.progress.issued()).await;
        let caught_up = async {
            let mut stream = round.head;
            let mut pause = FIRST_PAUSE;
            loop {
                if let Some(stream) = stream {
                    self.progress.applied_through_at_least(stream).await;
                }
                let head = self.progress.applied();
                if self.port.completeness_at_head(self.shard, head, head).await? {
                    return Ok::<Version, Anomaly>(head);
                }
                // A transaction is open at or below the head: its copy lands in the stream, above it.
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
                stream = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?.head;
            }
        };
        let Ok(head) = tokio::time::timeout(self.patience, caught_up).await else {
            return Err(Anomaly::from_code(crate::errors::SHARD_FRESH_BEHIND,
                "The shard's writer did not apply every frame its stream holds within the read's patience")
                .with_context("shard", self.shard.0.into()));
        };
        let head = head?;
        match basis {
            Some(basis) if basis > head => {
                self.await_complete(basis).await?;
                Ok(basis)
            }
            _ => Ok(head),
        }
    }
}

/// A fresh read across several shards (SHARD-v1 §4, E-FD1): the version `v_r` every touched shard answers at.
///
/// Each shard answers [`ShardReader::fresh`]; `v_r` is the highest of their heads, or the client's `basis` when it is
/// higher, and the read waits until every touched shard is complete through `v_r` (V5'). It never answers above the
/// version every touched shard was checked complete through: a frame a shard applies above it during the wait is
/// left out of the answer. A read of one shard is
/// [`ShardReader::fresh`] itself, so at N = 1 nothing more is asked.
pub async fn fresh_across(readers: &[ShardReader], basis: Option<Version>) -> Result<Version> {
    match readers {
        [] => Err(Anomaly::from_code(crate::errors::READ_EMPTY, "A read touches at least one shard")),
        [reader] => reader.fresh(basis).await,
        readers => {
            let heads = futures::future::try_join_all(readers.iter().map(|reader| reader.fresh(None))).await?;
            let v_r = heads.into_iter().chain(basis).max().unwrap_or(Version(0));
            futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(v_r))).await?;
            Ok(v_r)
        }
    }
}

/// What the serving layer reads a database of shards through (SHARD-v1 §4), taken from its runtime between two of its
/// requests: each running shard's reader, the placement map home last applied, and the version each split receiver was
/// born at. It is a value: a split or merge afterwards leaves it as it was, and a read through a retired writer's
/// reader is refused `Stale` by the one reader rule.
#[derive(Clone)]
pub struct ShardReads {
    pub readers: BTreeMap<ShardId, ShardReader>,
    pub placement: ShardPlacement,
    /// The `Place` version of each receiver split off while this runtime ran; a shard missing here contributes to the
    /// change feed from version 0.
    pub born: BTreeMap<ShardId, Version>,
    /// The read-only log and archive source for authenticating placed cuts.
    pub certificate_logs: Option<Arc<dyn super::evidence::CertificateFrames>>,
    pub(crate) reaction_deadlines: Option<Arc<dyn super::evidence::ReactionDeadlineSource>>,
    /// The database's fork family closure, which every read of an owner is admitted under (SHARD-v2 R52,
    /// [`ShardReads::admit_family`]).
    pub family: Arc<crate::FamilyClosure>,
}

/// One shard's part of a fresh read: the state its writer published, which holds every frame of its stream at or
/// below the read's version, and may hold later ones.
#[derive(Clone, Debug)]
pub struct ShardHead {
    pub shard: ShardId,
    pub head: HeadState,
}

/// A fresh read of some shards at one version (SHARD-v1 §4).
#[derive(Clone, Debug)]
pub struct FreshRead {
    pub version: Version,
    /// Each owner's state, admitted under [`FreshRead::family`] ([`admit_owner`](crate::admit_owner)).
    pub heads: Vec<ShardHead>,
    /// The committed family mask the read was admitted under (SHARD-v2 R52).
    pub family: Arc<LineageErasures>,
}

/// Where a row's deadline slot lives now: the shard that owns the row's place at home's head, and the database that
/// holds that shard's stream (SHARD-v2 R4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeadlineOwner {
    pub shard: ShardId,
    pub database: uuid::Uuid,
    /// The version of the `Place` that gave the shard the cell, `None` where none the map holds did (SHARD-v2 R63).
    pub place: Option<Version>,
    /// The owner's epoch under that `Place`, `None` for home.
    pub epoch: Option<u64>,
}

/// Who holds the deadline slots one address names (SHARD-v2 R4, R63, R73): the one holder of an ordinary row's slots, or of a
/// reaction custody address whose member place one shard owns whole; or, for a reaction custody address whose member place
/// several shards own cells of, every one of those owners, each holding its own custody slot of the cursor under the same
/// address (R57 §1). A custody slot moves only with its giver's last cell of the place
/// ([`crate::multi::topology::handoff::MovedPlaces::holds_reaction`]), so every custody slot of a place lies at one of the place's current owners,
/// and one firing's event lies in exactly one of their slots: the holder of one due is the custodian whose slot holds its event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeadlineHolders {
    /// The one holder of the address's slots.
    One(DeadlineOwner),
    /// The custodians of a split member place's cursor, in shard order, each judged adopted on a cell it owns of the place.
    Custodians(Vec<DeadlineOwner>),
}

impl DeadlineHolders {
    /// Every holder, the one or each custodian.
    pub fn owners(&self) -> &[DeadlineOwner] {
        match self {
            Self::One(owner) => std::slice::from_ref(owner),
            Self::Custodians(custodians) => custodians,
        }
    }

    /// The one holder, `None` for a split member place's custodians.
    pub fn one(&self) -> Option<&DeadlineOwner> {
        match self {
            Self::One(owner) => Some(owner),
            Self::Custodians(_) => None,
        }
    }
}

/// The holders of the reaction custody slots at a synthetic reaction address whose member place lies at `place` (SHARD-v2
/// R73): a reaction address names no row, so it is never located as an ordinary row's key would be. A place one shard owns
/// whole has that shard as its one holder, answered with the custody verdict of the place's anchor cell
/// ([`deadline_owner_in`]), and `Home` holds a place at home. A place several shards own has each of them as a custodian, each
/// answered with the custody verdict of the first cell it owns of the place, so a custodian that has not adopted the `Place`
/// that gave it its cells is refused retryably ([`DEADLINE_HOLDER_UNADOPTED`](crate::errors::DEADLINE_HOLDER_UNADOPTED)), as
/// an ordinary row's holder is: until then the giver's slot may still be the exact one.
pub fn reaction_holders_in(
    placement: &rtdb_fold_persisted::history::ShardPlacement, roots: &[rtdb_fold_persisted::catalog::ShardRoot], home: uuid::Uuid,
    place: rtdb_value::id::Place, live: impl Fn(ShardId, Version) -> bool,
) -> Result<DeadlineHolders> {
    let runs = placement.owners_at(place, placement.version())?;
    let mut first_cells: BTreeMap<ShardId, rtdb_value::cell::Cell> = BTreeMap::new();
    for (range, owner) in &runs {
        first_cells.entry(owner.shard).or_insert(rtdb_value::cell::Cell::At(range.start));
    }
    if first_cells.len() <= 1 {
        return deadline_owner_in(placement, roots, home, place.anchor_cell(), live).map(DeadlineHolders::One);
    }
    first_cells.into_values().map(|cell| deadline_owner_in(placement, roots, home, cell, &live)).collect::<Result<Vec<_>>>()
        .map(DeadlineHolders::Custodians)
}

/// The holder of the deadline slot of a row at `cell`, judged by the placement map alone (SHARD-v2 R63): the owner at the
/// map's newest `Place`, the `Place` that gave it the cell and its epoch, and the database that holds its stream, answered
/// only once the owner has adopted that `Place`.
///
/// **One rule of adoption** ([`rtdb_fold_persisted::history::Custody`]): the map holds home's durable record of the
/// receiver's `Adopted`, or `roots`, the shard roots home lists, hold a root of the receiver's own above the `Place`. `live`
/// is the one further piece of the same evidence a caller may hold, that the owner's own stream shows the `Adopted` before
/// home's record of it landed. The interval after a committed `Place` is refused retryably
/// ([`DEADLINE_HOLDER_UNADOPTED`](crate::errors::DEADLINE_HOLDER_UNADOPTED)); a cell with no pending handoff is answered at once. [`ShardReads::deadline_owner_of`] and the cell's hot-home replay of a head both answer through it.
pub fn deadline_owner_in(
    placement: &rtdb_fold_persisted::history::ShardPlacement, roots: &[rtdb_fold_persisted::catalog::ShardRoot], home: uuid::Uuid,
    cell: rtdb_value::cell::Cell, live: impl Fn(ShardId, Version) -> bool,
) -> Result<DeadlineOwner> {
    let custody = placement.custody_at(cell, placement.version(), roots)?;
    let owner = custody.owner;
    if let Some(place) = custody.place.filter(|_| !custody.adopted) {
        if !live(owner.shard, Version(place)) {
            return Err(Anomaly::from_code(crate::errors::DEADLINE_HOLDER_UNADOPTED,
                "The shard that owns the row's place has not adopted the Place that gave it the place, so its slots are not yet its own")
                .with_context("shard", owner.shard.0.into()).with_context("place", place.into()));
        }
    }
    let database = placement.stream_of(owner.shard).map_or(home, |own| own.database());
    Ok(DeadlineOwner { shard: owner.shard, database, place: custody.place.map(Version), epoch: owner.epoch })
}

/// What a birth at `u` does with a cell whose owner at `u` had not adopted the `Place` that gave it the cell (SHARD-v2 R60 P1 §4,
/// D-a): until the receiver's `Adopted`, the giver's slot is the exact one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unadopted {
    /// Refused retryably ([`DEADLINE_HOLDER_UNADOPTED`](crate::errors::DEADLINE_HOLDER_UNADOPTED)), as a live read is: a fork at
    /// `u = w` cut again later finds the `Place` adopted.
    Refuse,
    /// The giver's (the owner's ruling for D′ at `u = C`, whose cut is fixed by the loss): the shard that held the cell just
    /// below that `Place`, judged by the same rule at `u` in turn. A cell whose holder at `u` cannot be determined, the trail no
    /// longer reaching the versions it is judged at, is refused retryably.
    Giver,
}

/// [`deadline_owner_in`] as of the version `u` of a birth (SHARD-v2 R60 P1 §4, D-a): the owner of `cell` at `u`
/// (`owner_at(cell, u)`, never the map's head), the `Place` at or below `u` that gave it the cell and its epoch under it,
/// answered where the owner adopted that `Place` at or below `u`: home recorded its `Adopted` at a version at or below `u`, or
/// one of `roots` of the owner's own reaches past the `Place` with a frontier at or below `u`. A root whose frontier lies above
/// `u` proves no adoption at `u`, and no live stream is consulted, since a birth's `u` is fixed.
///
/// Where the owner had not adopted at `u`, the giver's slot was the exact one there, and `unadopted` decides: a fork refuses
/// retryably ([`Unadopted::Refuse`]); D′ takes the giver, the owner of `cell` just below that `Place`, its own adoption judged
/// at `u` too ([`Unadopted::Giver`], [`ShardPlacement::custody_judged`]), and refuses retryably only where the trail does not
/// reach the version a holder is judged at. The database is the one that held the holder's stream at `u`
/// ([`ShardPlacement::database_at`]: a giver merged above `u` is its retired database), home's for home and for a shard whose
/// stream lies in home's log. At N = 1 no `Place` exists and every cell is home's at every `u`.
///
/// [`ShardPlacement::custody_judged`]: rtdb_fold_persisted::history::ShardPlacement::custody_judged
/// [`ShardPlacement::database_at`]: rtdb_fold_persisted::history::ShardPlacement::database_at
pub fn deadline_owner_in_at(
    placement: &rtdb_fold_persisted::history::ShardPlacement, roots: &[rtdb_fold_persisted::catalog::ShardRoot], home: uuid::Uuid,
    cell: rtdb_value::cell::Cell, u: Version, unadopted: Unadopted,
) -> Result<DeadlineOwner> {
    let at_u: Vec<rtdb_fold_persisted::catalog::ShardRoot> = roots.iter().filter(|root| root.frontier <= u).cloned().collect();
    let mut at = u;
    loop {
        let custody = birth_custody(placement, cell, at, u, &at_u, unadopted)?;
        let owner = custody.owner;
        let Some(place) = custody.place.filter(|_| !custody.adopted) else {
            let database = placement.database_at(owner.shard, u.0).unwrap_or(home);
            return Ok(DeadlineOwner { shard: owner.shard, database, place: custody.place.map(Version), epoch: owner.epoch });
        };
        match unadopted {
            Unadopted::Refuse => {
                let refused = Anomaly::from_code(crate::errors::DEADLINE_HOLDER_UNADOPTED,
                    "At the birth's version the shard that owned the row's place had not adopted the Place that gave it the place");
                return Err(refused.with_context("shard", owner.shard.0.into()).with_context("place", place.into()).with_context("at", u.0.into()));
            }
            // The giver held the cell just below the `Place`; its own custody is judged at `u` by the same rule.
            Unadopted::Giver => at = Version(place.checked_sub(1).ok_or_else(|| undeterminable_at(u))?),
        }
    }
}

/// The custody of `cell` at `at`, judged at a birth's `u` against `at_u`, the listed roots at or below `u`
/// ([`ShardPlacement::custody_judged`](rtdb_fold_persisted::history::ShardPlacement::custody_judged)). Under
/// [`Unadopted::Giver`] (D′), a holder that cannot be determined is refused retryably, never guessed: where the trail does not
/// reach `at`, and where a shard other than home owns the cell by a `Place` at or below the trail's floor (a map restored from
/// a root holds no trail), whose adoption only a root of the owner's own at or below `u` above that floor proves. A fork keeps
/// the custody's own verdict.
pub(crate) fn birth_custody(
    placement: &rtdb_fold_persisted::history::ShardPlacement, cell: rtdb_value::cell::Cell, at: Version, u: Version,
    at_u: &[rtdb_fold_persisted::catalog::ShardRoot], unadopted: Unadopted,
) -> Result<rtdb_fold_persisted::history::Custody> {
    let custody = placement.custody_judged(cell, at.0, u.0, at_u).map_err(|error| undeterminable(error, unadopted, u))?;
    if unadopted == Unadopted::Giver && custody.owner.shard != ShardId::HOME && custody.place.is_none() {
        let floor = placement.trail_floor();
        if !at_u.iter().any(|root| root.shard == custody.owner.shard && root.frontier.0 > floor) {
            return Err(undeterminable_at(u).with_context("shard", custody.owner.shard.0.into()));
        }
    }
    Ok(custody)
}

/// A holder D′ cannot determine at `u` (the owner's ruling): refused retryably, never guessed. A fork keeps the trail's own error.
pub(crate) fn undeterminable(error: Anomaly, unadopted: Unadopted, u: Version) -> Anomaly {
    if unadopted == Unadopted::Giver && error.code == rtdb_fold_persisted::errors::PLACEMENT_TRIMMED { undeterminable_at(u) } else { error }
}

/// The retryable refusal of a holder D′ cannot determine at `u`.
pub(crate) fn undeterminable_at(u: Version) -> Anomaly {
    Anomaly::from_code(crate::errors::DEADLINE_HOLDER_UNADOPTED,
        "The holder of a cell's deadline slots at the birth's version cannot be determined: the placement trail does not reach it")
        .with_context("at", u.0.into())
}

/// [`reaction_holders_in`] as of the version `u` of a birth (SHARD-v2 R60 P1 §4, D-a): the owners of `place` at `u`
/// (`owners_at(place, u)`), each resolved by [`deadline_owner_in_at`] at `u` under `unadopted`. A place one shard held whole at
/// `u` has that shard's holder as its one holder, judged on the place's anchor cell; a place several shards held at `u` names
/// the holder of each run as a custodian, judged on the first cell it held of the place, each once (a run D′ gives to its giver
/// may name a holder another run names), and a birth joins their custody slots of the cursor by the rule a handoff joins them
/// (`Slots::reconcile_reaction`). An owner change after `u` changes nothing here.
pub fn reaction_holders_in_at(
    placement: &rtdb_fold_persisted::history::ShardPlacement, roots: &[rtdb_fold_persisted::catalog::ShardRoot], home: uuid::Uuid,
    place: rtdb_value::id::Place, u: Version, unadopted: Unadopted,
) -> Result<DeadlineHolders> {
    let runs = placement.owners_at(place, u.0).map_err(|error| undeterminable(error, unadopted, u))?;
    let mut first_cells: BTreeMap<ShardId, rtdb_value::cell::Cell> = BTreeMap::new();
    for (range, owner) in &runs {
        first_cells.entry(owner.shard).or_insert_with(|| rtdb_value::cell::Cell::At(range.start));
    }
    if first_cells.len() < 2 {
        return deadline_owner_in_at(placement, roots, home, place.anchor_cell(), u, unadopted).map(DeadlineHolders::One);
    }
    let mut holders: BTreeMap<ShardId, DeadlineOwner> = BTreeMap::new();
    for cell in first_cells.into_values() {
        let holder = deadline_owner_in_at(placement, roots, home, cell, u, unadopted)?;
        holders.entry(holder.shard).or_insert(holder);
    }
    let mut holders: Vec<DeadlineOwner> = holders.into_values().collect();
    Ok(if holders.len() == 1 { DeadlineHolders::One(holders.remove(0)) } else { DeadlineHolders::Custodians(holders) })
}

/// The cell a birth's deadline selector reads a row's slots at (SHARD-v2 R60 P1 §4): use the
/// child's typed `locator`, whose lineage keys are the parent's, so the child's cells are the parent's. In a debug build it
/// checks that a placed typed row's cell is its iid's first eight bytes, the cell the catalog's `PartitionShare` reads it at.
pub fn birth_cell_of(locator: &rtdb_tx::typed::placer::Locator, head: &HeadState) -> BirthCellOf {
    let locator = locator.clone();
    let head = head.clone();
    Arc::new(move |row: &rtdb_history::row_deadline::RowAddress| {
        let cell = locator.cell(&row.table, &row.row_key);
        if cfg!(debug_assertions)
            && let rtdb_value::cell::Cell::At(_) = cell
            && rtdb_typed::model::typed_table(&row.table.schema, &row.table.table)
            && head.snapshot().tenancy_namespace(&row.table).is_none()
            && let Ok(iid) = rtdb_tx::typed::placer::row_iid(
                head.snapshot().lineage_keys(), head.snapshot().placement(&row.table), &row.table, &row.row_key)
        {
            debug_assert_eq!(cell, rtdb_value::cell::Cell::At(iid.cell()), "a placed row's cell is its iid's first eight bytes");
        }
        cell
    })
}

/// The cell function of a birth's deadline selector ([`birth_cell_of`]).
pub type BirthCellOf = Arc<dyn Fn(&rtdb_history::row_deadline::RowAddress) -> rtdb_value::cell::Cell + Send + Sync>;

impl ShardReads {
    /// The read side of a certified follower, which runs no shard runtime and so has no writer's readers (SHARD-v2 ix-placeset):
    /// each owner the follower folded is a remote reader ([`ShardProgress::remote`]) publishing the head the follower read it at, complete
    /// through the version of its stream the follower reached, and reaching home through `port`. Everything a pinned cut
    /// asks of a live owner (its completeness beyond what the follower folded, the line's time, the lease that holds its retention
    /// at home) is asked of home, so [`ShardReads::pin_cut_for_membership`] and the placed reads that open through it run at a
    /// follower exactly as at a writer. `home_epoch` is the writer epoch the follower follows; an owner's own epoch is the one home's
    /// placement map names. `committed` is the family mask the follower's read admission took, which every owner is admitted under
    /// ([`FamilyClosure::committed`]). The follower writes nothing: it holds no seal, so a certificate asked of it is refused Busy.
    pub fn following(
        parts: impl IntoIterator<Item = (ShardId, HeadState, Version)>, placement: ShardPlacement, home_epoch: WriterEpoch,
        port: Arc<dyn ShardPort>, committed: Arc<LineageErasures>,
    ) -> Result<Self> {
        let mut readers = BTreeMap::new();
        for (shard, head, streamed) in parts {
            let epoch = if shard == ShardId::HOME { home_epoch.0 } else {
                placement.epoch(shard).ok_or_else(|| not_running(shard))?
            };
            let progress = ShardProgress::remote(streamed, epoch);
            progress.publish(&head, streamed);
            readers.insert(shard, ShardReader::new(shard, home_epoch, Arc::clone(&port), progress));
        }
        Ok(Self { readers, placement, born: BTreeMap::new(), certificate_logs: None, reaction_deadlines: None, family: crate::FamilyClosure::committed(committed) })
    }
}

impl ShardReads {
    /// The holders of the slots stored at `row_key` of `table`, resolved from this placement map at its head
    /// (`owner_at(cell, head)`): the shard a due armed under `home` reaches when it fires, whichever shard armed it. A
    /// shard whose stream lives in home's log holds its slots in `home`; one with its own database holds them there. The
    /// row's cell is located by its table's placement in home's published head, and its slot lies at that cell (SHARD-v2
    /// R57 §1); with no home head published here nothing is placed that this runtime could resolve, and the row lies at
    /// `Home`. Answers only once the owner has adopted the `Place` that gave it the cell ([`Self::deadline_owner_of`]).
    ///
    /// A synthetic reaction address (row-key prefix `0xffff`, the interest id, the member place) resolves by its member
    /// place's custody ([`reaction_holders_in`], SHARD-v2 R73), never as an ordinary row's key: one holder where one shard
    /// owns the place, each custodian where several do.
    pub fn deadline_holders(&self, home: uuid::Uuid, table: &rtdb_value::id::TableRef, row_key: &[u8]) -> Result<DeadlineHolders> {
        let head = self.readers.get(&ShardId::HOME).and_then(|reader| reader.head());
        if let Some((member, _)) = rtdb_typed::submit::reaction::ReactionAddress::parts(row_key) {
            let place = match &head {
                Some(head) => rtdb_tx::typed::placer::declared_place(head, table, member),
                None => rtdb_value::id::Place::Home,
            };
            let listed = head.as_ref().map_or(&[][..], |head| head.catalog().shard_roots());
            return reaction_holders_in(&self.placement, listed, home, place, |shard, place| {
                self.readers.get(&shard).is_some_and(|reader| reader.adopted(place))
            });
        }
        let cell = match head {
            Some(head) => crate::owner::writer::row_cell(&head, table, row_key)?,
            None => rtdb_value::cell::Cell::Home,
        };
        self.deadline_owner_of(home, cell).map(DeadlineHolders::One)
    }

    /// [`Self::deadline_owner`] for a row at `cell`: the shard `owner_at(cell, head)` names, where the head is the
    /// placement map's newest `Place`, answered with the `Place` version and owner epoch it holds the cell under and the
    /// database that holds its stream (SHARD-v2 R63).
    ///
    /// The slots of a moved cell lie at the receiver only once the receiver has adopted the `Place`: the handoff carries the
    /// giver's slot snapshot before its `Adopted`, so between a committed `Place` and `Adopted` the giver's slot is the exact
    /// one and the receiver holds none. That interval is refused retryably
    /// ([`DEADLINE_HOLDER_UNADOPTED`](crate::errors::DEADLINE_HOLDER_UNADOPTED)), so a caller keeps its invitation and its
    /// fired-index record, and a missing slot after adoption is never mistaken for the interval. A cell no `Place` ever moved,
    /// or one home owns, is answered at once.
    ///
    /// The verdict is the placement map's ([`ShardPlacement::custody_at`](rtdb_fold_persisted::history::ShardPlacement::custody_at)):
    /// home's durable record of the receiver's `Adopted`, or a root of the receiver's own that home lists above the `Place`,
    /// the one rule the cell's hot-home replay judges by too. A reader of the owner that has seen the `Adopted` in its own
    /// stream answers it before home's record lands, which is the same evidence, one step earlier.
    pub fn deadline_owner_of(&self, home: uuid::Uuid, cell: rtdb_value::cell::Cell) -> Result<DeadlineOwner> {
        let listed = self.readers.get(&ShardId::HOME).and_then(|reader| reader.head());
        let roots = listed.as_ref().map_or(&[][..], |head| head.catalog().shard_roots());
        deadline_owner_in(&self.placement, roots, home, cell, |shard, place| {
            self.readers.get(&shard).is_some_and(|reader| reader.adopted(place))
        })
    }

    /// Every shard the placement map gives a range, and home: the shards a read no `PLACE BY` predicate bounds touches
    /// (SHARD-v1 §4). It comes from placement, never from the writers running here: a placed shard no writer runs for
    /// is still an owner of ranges the read touches, and [`ShardReads::fresh`] refuses it Busy
    /// ([`SHARD_INCOMPLETE`]) instead of answering short of it or moving a feed past versions it may still write.
    pub fn every_shard(&self) -> BTreeSet<ShardId> {
        std::iter::once(ShardId::HOME)
            .chain(self.placement.shards().filter(|shard| !self.placement.ranges_of(*shard).is_empty()))
            .collect()
    }

    /// Home and the owners of the named places and row cells at one cut (recovery boundary RF1).
    pub fn owners_of_footprint(&self, places: &BTreeSet<Place>, cells: &BTreeSet<u64>, at: Version) -> Result<BTreeSet<ShardId>> {
        let mut owners = BTreeSet::from([ShardId::HOME]);
        for &place in places {
            owners.extend(self.placement.owner_shards_at(place, at.0)?);
        }
        for &cell in cells {
            owners.insert(self.owner_at(rtdb_value::cell::Cell::At(cell), at)?.shard);
        }
        Ok(owners)
    }

    /// The shard that owns `cell` at the cut `cut`, and its epoch then (SHARD-v2 ix-interface 1, R57 §2): home at every
    /// cut of a database of one shard. The one owner of a row. The query layer routes a row by it, so a cell a `Place` moved
    /// at `v` has its old owner below `v` and its new one from `v`, and a failover (a `Place` at epoch + 1) changes the epoch
    /// at its version. Answered from the placement map's `Place` records, or from the root checkpoint's map where home's log
    /// is trimmed; a cut below that is refused `rtdb.shard/placement-trimmed`.
    pub fn owner_at(&self, cell: rtdb_value::cell::Cell, cut: Version) -> Result<rtdb_fold_persisted::history::PlaceOwner> {
        self.placement.owner_at(cell, cut.0)
    }

    /// The owners of every cell of `place` at the cut `cut`, with the cells each holds, in cell order: a place-scoped read
    /// asks each of them and sums or conjoins the answers, which tile the place's cell space ([`crate::tiling`]).
    pub fn owners_at(
        &self, place: rtdb_value::id::Place, cut: Version,
    ) -> Result<Vec<(rtdb_value::cell::CellRange, rtdb_fold_persisted::history::PlaceOwner)>> {
        self.placement.owners_at(place, cut.0)
    }

    /// The one owner of the whole of `place` at the cut `cut`, `None` where several shards own cells of it: the fast path of
    /// a place that was never split.
    pub fn sole_owner_at(&self, place: rtdb_value::id::Place, cut: Version) -> Result<Option<rtdb_fold_persisted::history::PlaceOwner>> {
        self.placement.sole_owner_at(place, cut.0)
    }

    /// The version `shard` was born at: it contributes to the change feed only above it.
    pub fn born(&self, shard: ShardId) -> Version { self.born.get(&shard).copied().unwrap_or(Version(0)) }

    /// The shards a read or feed over `places` waits on (SHARD-v2 R58, RECONCILED-52 item 3): the owners of those places
    /// at `after` and at every version of `(after, through]`, never every shard. No places is every shard's, as a feed
    /// that selects none follows the whole table. A stalled shard that owns none of the places holds nothing back.
    pub fn owners_of_places(
        &self, places: Option<&BTreeSet<rtdb_value::id::Place>>, after: Version, through: Version,
    ) -> Result<BTreeSet<ShardId>> {
        let Some(places) = places.filter(|places| !places.is_empty()) else { return Ok(self.every_shard()) };
        let mut owners = BTreeSet::new();
        for place in places {
            owners.extend(self.placement.owners_between(*place, after.0, through.0)?);
        }
        Ok(owners)
    }

    /// Asks home for a durable Mark at or above `through` (SHARD-v2 §3, on demand): what a follower or a feed that sees
    /// only logs needs before it proves every shard complete through `through`. Returns the `w` of the newest durable
    /// Mark; refused Busy ([`SHARD_INCOMPLETE`]) where no writer runs here to ask home through.
    pub async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> {
        let reader = self.readers.values().next().ok_or_else(|| not_running(ShardId::HOME))?;
        reader.mark(through, principal).await
    }

    /// The history floor in force now across the shards this runtime serves: the highest raise any of them has folded
    /// (SHARD-v2 A13, A21). A raise is answered only once every shard folded it, so after the answer every shard holds
    /// it; this is the one function a shard follower's bounded-read admission calls for "the floor in force now"
    /// (the follower mechanism of the unsharded database, `rt-raise-2`, replaces its body when it lands).
    pub fn floor_in_force(&self) -> Option<rtdb_fold_persisted::history::RaisedFloor> {
        self.readers.values().filter_map(ShardReader::raised_floor).max_by_key(|raised| raised.position)
    }

    /// Refuses [`rtdb_writer::errors::CUT_RETIRED`] a read at the version `at` below the history floor in force now
    /// ([`ShardReads::floor_in_force`]): an exact or pinned read of a version a raise retired, whatever state the shard
    /// it reads had folded at `at`.
    pub fn require_not_retired(&self, at: Version) -> Result<()> { retired_below(self.floor_in_force(), at) }

    /// A fresh read of `shards` ([`fresh_across`]): the version every one answers at, and the state each published once
    /// it was complete through it. One shard is its own fresh read, which never waits on another. A shard no writer
    /// runs for here is refused [`SHARD_INCOMPLETE`] (Busy): its writer is being failed over or moved.
    ///
    /// Every owner's state is admitted under the committed family mask read once the owners were complete
    /// ([`ShardReads::admit_family`], SHARD-v2 R52), so the read shows no version an erase by unit acknowledged before it closed.
    pub async fn fresh(&self, shards: &BTreeSet<ShardId>, basis: Option<Version>) -> Result<FreshRead> {
        // A giver a merge retired runs no writer: its receivers' adopted state holds its history (`retired_history`).
        let readers = self.readable(shards).iter().map(|shard| self.readers.get(shard).cloned().ok_or_else(|| not_running(*shard)))
            .collect::<Result<Vec<ShardReader>>>()?;
        let version = fresh_across(&readers, basis).await?;
        self.require_not_retired(version)?;
        let family = self.admit_family().await?;
        let heads = readers.iter().map(|reader| {
            let head = reader.head().ok_or_else(|| not_running(reader.shard()))?;
            Ok(ShardHead { shard: reader.shard(), head: crate::admit_owner(&head, &family) })
        }).collect::<Result<Vec<ShardHead>>>()?;
        Ok(FreshRead { version, heads, family })
    }

    /// The committed family mask a read of these owners is admitted under (SHARD-v2 R52): the database's family closure read
    /// afresh at the family's publication boundary ([`FamilyClosure::admit`](crate::FamilyClosure::admit)), never a member's
    /// resolution of it. Every owner state the shard runtime hands a read is admitted under it ([`admit_owner`](crate::admit_owner)):
    /// [`ShardReads::fresh`] and [`ShardReads::pin_cut`], which every pinned, ranked, witness, certified and coverage read opens.
    pub async fn admit_family(&self) -> Result<Arc<LineageErasures>> {
        let ancestors = self.readers.values().find_map(ShardReader::head)
            .map(|head| head.meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect())
            .unwrap_or_default();
        self.family.admit(ancestors).await
    }
}

/// SHARD-v2 R1 at every shard: a read at the version `at` is refused [`rtdb_writer::errors::CUT_RETIRED`] when it lies below the
/// history floor `floor`, the raise in force. A read at the floor is answered, as the unsharded read at its floor is.
/// The one rule every read path of a shard applies, live, sealed, exact or a follower's.
pub fn retired_below(floor: Option<rtdb_fold_persisted::history::RaisedFloor>, at: Version) -> Result<()> {
    match floor {
        Some(raised) if at.0 < raised.position => Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED,
            "A read below the history floor is refused: the history below it is retired")
            .with_context("floor", raised.position.into())),
        _ => Ok(()),
    }
}

/// Refuses a cut below a shard trim's frontier on the shared version line (R107).
pub(crate) fn require_retained(at: Version, floor: Version) -> Result<()> {
    if at < floor {
        return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "A shard's retained floor is above this cut")
            .with_context("floor", floor.0.into()));
    }
    Ok(())
}

pub(crate) fn not_running(shard: ShardId) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "No writer of a shard the read touches serves here")
        .with_context("shard", shard.0.into())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn a_flushed_receivers_checkpoint_does_not_count_as_its_adoption() {
        let progress = super::ShardProgress::new(super::Version(2), 1);
        let place = super::Version(3);
        progress.flushed_handoff_pending(place);
        progress.note_rooted(super::Version(4));
        assert!(!progress.adopted(place));
        assert!(tokio::time::timeout(std::time::Duration::from_millis(1), progress.adopted_through(place)).await.is_err());
        progress.note_adopted(place);
        assert!(progress.adopted(place));
        progress.adopted_through(place).await;
    }

    use super::*;

    #[test]
    fn a_read_below_the_raised_floor_is_refused_cut_retired_and_a_read_at_it_is_answered() {
        let raised = rtdb_fold_persisted::history::RaisedFloor { position: 7, time: Timestamp(70) };
        assert_eq!(retired_below(Some(raised), Version(6)).unwrap_err().code.name, rtdb_writer::errors::CUT_RETIRED.name);
        retired_below(Some(raised), Version(7)).unwrap();
        retired_below(Some(raised), Version(8)).unwrap();
        retired_below(None, Version(0)).unwrap();
    }

    #[tokio::test]
    async fn a_pin_holds_the_shard_s_floor_at_its_lowest_version_until_every_pin_there_drops() {
        let progress = ShardProgress::new(Version(3), 1);
        assert_eq!(progress.pinned_floor(), None);
        let high = progress.pin(Version(9)).await.unwrap();
        let low = progress.pin(Version(4)).await.unwrap();
        let again = progress.pin(Version(4)).await.unwrap();
        assert_eq!(progress.pinned_floor(), Some(Version(4)));
        assert_eq!(low.at(), Version(4));
        drop(low);
        assert_eq!(progress.pinned_floor(), Some(Version(4)), "a second pin at the same version still holds it");
        drop(again);
        assert_eq!(progress.pinned_floor(), Some(Version(9)), "the floor rises to the next pin");
        drop(high);
        assert_eq!(progress.pinned_floor(), None);
    }

    #[tokio::test]
    async fn a_waiter_on_a_shard_s_progress_wakes_once_its_writer_applies_a_later_version() {
        let progress = ShardProgress::new(Version(3), 1);
        let waiter = tokio::spawn({
            let progress = Arc::clone(&progress);
            async move { progress.applied_after(Version(3)).await }
        });
        progress.applied_through(Version(3));
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "the head it saw does not wake it");
        progress.applied_through(Version(5));
        tokio::time::timeout(Duration::from_secs(5), waiter).await.expect("a later version wakes it").unwrap();
        tokio::time::timeout(Duration::from_secs(5), progress.applied_after(Version(4))).await
            .expect("a head already above the one seen answers at once");
    }
}
