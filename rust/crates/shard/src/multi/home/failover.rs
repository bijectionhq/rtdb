//! Home failover (SHARD-v2 §7, V9′): what a new home does before it grants anything, and which frames of the old home
//! stay valid across it.
//!
//! **The new home, in order.**
//! 1. It reads its installed end: [`HomeResume::of_frames`](super::HomeResume::of_frames) over the log it holds.
//! 2. It resumes above `lease_v` and `lease_t` of the last durable Mark ([`Home::resuming`](super::Home::resuming)).
//! 3. It beacons every shard with its new home epoch ([`Home::beacon`]).
//! 4. It grants nothing until every shard that writes its own log has registered the new home epoch or been failed over
//!    ([`Registry`]): a grant waits in [`Home::grant_for`](super::Home) while the registry holds. A shard registers when
//!    its port turns to the new home ([`OwnLogPort::follow`](crate::OwnLogPort::follow)), and its successor
//!    registers once the Logkeeper head CAS that installed it completed ([`Home::successor_registered`]). A shard that
//!    has not registered within one detection interval is the caller's to fail over ([`Home::await_registration`]).
//!
//! Every shard must register, not each as it comes. A deposed home may still hold unused versions inside its lease: were
//! the new home to acknowledge `T1` above `lease_v` while one shard had not registered, the zombie could grant `T2` at a
//! version below `lease_v` on that shard and acknowledge it after `T1`, which breaks strict serializability.
//!
//! **New grants and frames already granted.** A shard refuses a new grant carrying an older home epoch
//! ([`ShardWriter::register_home`](crate::ShardWriter)); stage 1's refusal of every frame of an old home epoch is
//! gone. A frame the old home granted before its shard registered stays valid across the failover iff [`Takeover::admits`]
//! and the checks around it hold:
//! 1. its version is at or below `lease_v` and its time at or below `lease_t`;
//! 2. its shard's own Logkeeper epoch is current;
//! 3. no grant above `lease_v` was ever issued (the lease is durable in a Mark before any grant above it, so this holds
//!    of the old home by construction: [`Home::check_lease`] takes no grant past the lease the landed Mark names);
//! 4. no grant to a shard other than home was issued above an uncommitted gating global (SHARD-v2 §5): the visible-class
//!    globals the old home took and the installed end does not hold ([`HomeResume::gating_over`](super::HomeResume::gating_over)),
//!    which also arm the resumed gate until the new home reads its stream back (A21, [`Home::recover_lost`]);
//! 5. any `Xact` it depends on is not void: the new home decided every transaction its Marks name through the
//!    coordinator's installed end ([`Home::resolve_resumed`]), and refuses a frame of a voided one.
//!
//! A frame that fails a condition is void: its batch is refused definitely, its versions are released, and its shard
//! re-admits the work at fresh versions.

use crate::HeadPlacement as _;
use crate::write::placement::HeadFold;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::PlacedRecord as Record;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use crate::{FrameBatch, ShardFrame};
use super::super::xacts::{XactEnd, held::UnsettledHold};
use super::{Home, HomeResume, HomeState, ShardPlacement};

#[derive(Clone, Copy)]
pub(super) enum OwnerIntake {
    Quiescing(u64),
    Resting,
    Running(u64),
}

/// The shards that write their own logs and have neither registered a resumed home's epoch nor been failed over.
#[derive(Default)]
pub(super) struct Registry {
    awaiting: BTreeSet<ShardId>,
    loss_evidence: BTreeMap<ShardId, (u64, Option<UnsettledHold>)>,
    /// R87 X.37.5: each coordinator's V9′ answer, its undecided grants, kept until the round folds them (X.37.2).
    undecided: BTreeMap<ShardId, Vec<crate::UndecidedGrant>>,
    /// R87 X.37.2: whether the round's answers still wait to be folded into the ledger. Home grants nothing until they are.
    unfolded: bool,
    /// R87 X.37.2, X.37.5: whether home's own answer is still to come: the durable `Held`s of home and of every owner whose
    /// stream lies in home's log, read from home's data stream ([`Home::relearn_home_log_helds`]). The round folds after it.
    home_log: bool,
}

impl Registry {
    /// The registry of a home that resumed with `shards` writing their own logs: a fresh home awaits none. A round with no
    /// owner to answer has nothing to fold: home's own `Held`s are relearned from its data stream as it resumes.
    pub(super) fn seeded(shards: BTreeSet<ShardId>) -> Self {
        let unfolded = !shards.is_empty();
        Self { awaiting: shards, loss_evidence: BTreeMap::new(), undecided: BTreeMap::new(), unfolded, home_log: unfolded }
    }

    /// Whether some shard has not registered, or the round's answers are not folded yet: home grants nothing (X.37.2).
    pub(super) fn holds(&self) -> bool { !self.awaiting.is_empty() || self.unfolded }

    /// The shards that have not registered.
    pub(super) fn awaiting(&self) -> Vec<ShardId> { self.awaiting.iter().copied().collect() }

    /// Only the owners of this loss, and only after their durable barriers, may fail to answer this round.
    fn awaiting_loss(&self, lost: &BTreeSet<ShardId>, placement: &ShardPlacement) -> Option<ShardId> {
        self.awaiting.iter().copied().find(|shard| {
            !lost.contains(shard) || !placement.epoch(*shard).is_some_and(|epoch| placement.has_fence_intent(*shard, epoch))
        })
    }

    pub(super) fn clear_loss_evidence(&mut self) { self.loss_evidence.clear(); }

    /// Records that `shard` registered. Returns whether it was awaited.
    pub(super) fn register(&mut self, shard: ShardId) -> bool { self.awaiting.remove(&shard) }
}

/// Why the new home voids a frame the old home granted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Void {
    /// Its version lies above `lease_v` (condition 1).
    AboveLeaseVersion,
    /// Its time lies above `lease_t` (condition 1).
    AboveLeaseTime,
    /// It lies above a gating global the old home had not committed (condition 4).
    AboveGatingGlobal(Version),
}

impl Void {
    fn message(self) -> String {
        match self {
            Self::AboveLeaseVersion => "The frame's version lies above the lease the old home held".to_owned(),
            Self::AboveLeaseTime => "The frame's time lies above the lease the old home held".to_owned(),
            Self::AboveGatingGlobal(global) => format!("The frame lies above the gating global at version {}, which the old home had not committed", global.0),
        }
    }
}

/// What a resumed home knows of the grants the old home made (SHARD-v2 §7): the lease of the last durable Mark, and the
/// gating globals the old home had begun and its installed end does not hold.
pub(super) struct Takeover {
    lease_v: Version,
    lease_t: Timestamp,
    /// The versions of visible-class globals the old home began and had not committed.
    gating: BTreeSet<Version>,
}

impl Takeover {
    pub(super) fn new(lease_v: Version, lease_t: Timestamp, gating: BTreeSet<Version>) -> Self { Self { lease_v, lease_t, gating } }

    /// The global at `version` landed: the readback found it in the log, so a frame above it is no longer above an
    /// uncommitted one (A21).
    pub(super) fn committed(&mut self, version: Version) { self.gating.remove(&version); }

    /// Whether a frame of the old home's at `version`, whose transaction took `time` if it took one, is valid across the
    /// failover (conditions 1 and 4).
    pub(super) fn admits(&self, version: Version, time: Option<Timestamp>) -> std::result::Result<(), Void> {
        if version > self.lease_v {
            return Err(Void::AboveLeaseVersion);
        }
        if time.is_some_and(|time| time > self.lease_t) {
            return Err(Void::AboveLeaseTime);
        }
        match self.gating.iter().find(|global| **global < version) {
            Some(global) => Err(Void::AboveGatingGlobal(*global)),
            None => Ok(()),
        }
    }
}

/// The definite refusal of a frame the failover voids: its shard re-admits it.
fn void_frame(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::SHARD_STALE, message.to_owned()) }

/// The time `frame` took, if it is a transaction, as a resume reads it.
fn frame_time(frame: &ShardFrame) -> Result<Option<Timestamp>> {
    let mut read = HomeResume::after(Version(0), None);
    read.observe(&frame.record, &frame.sections)?;
    Ok(read.last_time)
}

impl HomeState {
    /// Admits the frames of `batch`, which the old home granted (its home epoch is below this home's), under SHARD-v2 §7
    /// (see the module). The shard's own epoch is current (condition 2), each version lies above the last one appended
    /// for its stream (V1) and within the old lease with its time (1), and none lies above a gating global (4). Home's own
    /// stream has no such frame: its writer is replaced with it.
    pub(super) fn admit_granted_before(&self, meta: &rtdb_fold_persisted::history::DbHead, batch: &FrameBatch) -> Result<()> {
        let home = self.sequencer.home_epoch();
        let takeover = self.takeover.as_ref()
            .filter(|_| batch.home_epoch < home && batch.shard != ShardId::HOME)
            .ok_or_else(|| void_frame("The frame's home epoch is no longer current"))?;
        if meta.shard_placement().epoch(batch.shard) != Some(batch.epoch) {
            return Err(void_frame("The frame's shard epoch is no longer current"));
        }
        let mut previous = self.streams.get(&batch.shard).copied();
        for frame in &batch.frames {
            if previous.is_some_and(|previous| frame.version <= previous) {
                return Err(void_frame("The frame's version is not above the last one appended for its stream"));
            }
            previous = Some(frame.version);
            if self.own.unknown_through.get(&batch.shard).is_some_and(|received| frame.version > *received) {
                return Err(void_frame("The shard released the old grant at registration"));
            }
            if let Record::Shard(rtdb_shard_proof::record::ShardRecord::Xact { v, .. }) = &frame.record
                && self.xacts.end(Version(*v)) == Some(XactEnd::Void)
            {
                return Err(void_frame("The frame's cross-shard transaction was voided"));
            }
            takeover.admits(frame.version, frame_time(frame)?).map_err(|void| void_frame(&void.message()))?;
        }
        Ok(())
    }
}

impl Home {
    /// Reconcile an owner's unreceived suffix before opening its registry entry (R87 E.4/T1).
    /// The port has already stopped accepting replies from the old Home.
    pub(crate) async fn register_owner_ranges(
        self: &Arc<Self>, shard: ShardId, received_through: Option<Version>,
    ) -> Result<()> {
        if self.register_barred_owner_evidence(shard).await? {
            return Ok(());
        }
        let Some(received) = received_through else {
            self.registered(shard);
            return Ok(());
        };
        let (read_from, log, placement) = {
            let state = self.lock();
            if !state.registry.awaiting.contains(&shard) {
                return Ok(());
            }
            let log = state.own.readers.get(&shard).cloned().ok_or_else(|| Anomaly::from_code(
                rtdb_log::errors::LOG_UNAVAILABLE, "The registering owner's stream has no reader",
            ))?;
            (state.xacts.unreceived_scoped(shard, received).first().copied(), log, state.meta.shard_placement().clone())
        };
        let frames = match read_from {
            Some(first) => log.stream_end(shard, Version(first.0.saturating_sub(1))).await?,
            None => Vec::new(),
        };
        // R87 X.37.2, X.37.5: the holder's V9′ answer, read after its in-flight settlement (the caller holds its append
        // boundary, SL′): its one unresolved durable `Held` (M4a), with the seat epoch and the committed time its header carries.
        let listed = match UnsettledHold::recover(shard, &log.stream_end(shard, Version(0)).await?, placement.mark_fold_state().undone())? {
            Some(hold) => {
                let corrupted = |message: &str| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, message.to_owned())
                    .with_context("shard", shard.0.into()).with_context("version", hold.slots.held_at.0.into());
                let stamp = log.frame_stamp(shard, hold.slots.held_at).await?
                    .ok_or_else(|| corrupted("The listed Held's frame is not on the holder's stream"))?;
                let time = stamp.time.ok_or_else(|| corrupted("A Held's frame header carries no committed time"))?;
                Some((hold, stamp.epoch, time))
            }
            None => None,
        };
        if self.register_barred_owner_evidence(shard).await? {
            return Ok(());
        }
        let lead = {
            let mut state = self.lock();
            let placement = state.meta.shard_placement();
            let epoch = placement.epoch(shard);
            if epoch.is_some_and(|epoch| placement.has_fence_intent(shard, epoch)) {
                return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "The registering owner epoch is barred"));
            }
            if !state.registry.awaiting.contains(&shard) {
                return Ok(());
            }
            // M4b: a listed `Held` re-enters the ledger held and acknowledged at its own slots. While the seat keeps the epoch
            // it was written under, its terminal slot stays outstanding, so the terminal lands there (X4″, V1-H).
            if let Some((hold, held_epoch, held_time)) = &listed
                && let Some(terminal_at) = state.xacts.relearn_held(shard, hold, *held_epoch, *held_time, epoch)?
            {
                state.outstanding.entry(shard).or_default().insert(terminal_at);
            }
            state.registry.register(shard);
            for frame in &frames {
                state.land_xact(shard, &frame.record);
            }
            for v in state.xacts.unreceived_scoped(shard, received) {
                state.void_xact(v);
            }
            if let Some(unknown) = state.own.unknown_through.get_mut(&shard) {
                *unknown = (*unknown).min(received);
            }
            state.fold_round_if_complete()?;
            self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        self.lead_detached(lead);
        Ok(())
    }

    /// The caller holds its append boundary while Home reads back its registration answer.
    /// The barred path records only Held evidence and never opens the seat's registry entry.
    pub(in crate::multi) async fn register_barred_owner_evidence(&self, shard: ShardId) -> Result<bool> {
        let (epoch, log, placement) = {
            let state = self.lock();
            let placement = state.meta.shard_placement();
            let Some(epoch) = placement.epoch(shard).filter(|epoch| placement.has_fence_intent(shard, *epoch)) else {
                return Ok(false);
            };
            if !state.loss_epochs.get(&shard).is_some_and(|(at, _)| *at == epoch) {
                return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "The registering owner epoch is barred"));
            }
            let log = state.own.readers.get(&shard).cloned().ok_or_else(|| Anomaly::from_code(
                rtdb_log::errors::LOG_UNAVAILABLE, "The barred owner's registration has no settled stream reader",
            ))?;
            (epoch, log, placement.clone())
        };
        let frames = log.stream_end(shard, Version(0)).await?;
        let held = UnsettledHold::recover(shard, &frames, placement.mark_fold_state().undone())?;
        let mut state = self.lock();
        if state.meta.shard_placement().epoch(shard) == Some(epoch)
            && state.loss_epochs.get(&shard).is_some_and(|(at, _)| *at == epoch)
        {
            state.registry.loss_evidence.insert(shard, (epoch, held));
        }
        drop(state);
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        Ok(true)
    }

    pub(in crate::multi) fn loss_registration_evidence(&self, shard: ShardId, epoch: u64) -> Option<Option<UnsettledHold>> {
        self.lock().registry.loss_evidence.get(&shard).filter(|(at, _)| *at == epoch).map(|(_, held)| *held)
    }

    /// Records that `shard`, a shard that writes its own log, registered this home's epoch: its port turned to this home.
    /// A grant waiting on the registry asks again once the last one did.
    pub(crate) fn registered(&self, shard: ShardId) {
        let registered = {
            let mut state = self.lock();
            let registered = state.registry.register(shard);
            // R87 X.37.2: a round that does not fold keeps every grant refused; the anomaly is the operator's.
            if let Err(error) = state.fold_round_if_complete() {
                tracing::error!(%error, "Home's V9′ round did not fold; it grants nothing");
            }
            registered
        };
        if registered {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
    }

    /// R87 X.37.2, X.37.5: home's own V9′ answer. Home and every owner whose stream lies in home's log hold their `Held`s on
    /// home's data stream, which only home appends, so nothing is in flight on them once home resumed (SL′). Home reads each
    /// such stream back, recovers its one unresolved durable `Held`, and relearns it exactly as it relearns a registering
    /// owner's ([`XactLedger::relearn_held`](super::super::xacts::XactLedger::relearn_held)): at its own slots, at the time its
    /// frame header carries (X.37.5), under the seat epoch it was written under. While that seat keeps the epoch, the
    /// terminal slot stays outstanding and the terminal lands at t_p; a moved epoch released it (X.4).
    ///
    /// A home-log owner's epoch is its frame's seat epoch. Home's own stream carries none, so home's epoch at a `Held` is the
    /// newest `Lease` below it on its stream: a take that reserves home's slots names a coordinator writing its own log, so
    /// it waited for a lease of the granting home (V7). A `Held` with no lease below it was written under no epoch this home
    /// holds, and its slots are released. The round folds only once this answer is in ([`Registry`]). A resumed home calls
    /// this once, as it beacons ([`Home::beacon`]); a second call answers nothing.
    pub(crate) async fn relearn_home_log_helds(self: &Arc<Self>) -> Result<()> {
        let (shards, undone) = {
            let state = self.lock();
            if !state.registry.home_log {
                return Ok(());
            }
            let placement = state.meta.shard_placement();
            let shards: Vec<ShardId> = std::iter::once(ShardId::HOME).chain(placement.shards().filter(|shard| {
                *shard != ShardId::HOME && placement.stream_of(*shard).is_none() && placement.epoch(*shard).is_some()
            })).collect();
            (shards, placement.mark_fold_state().undone().to_vec())
        };
        let mut listed = Vec::new();
        for shard in shards {
            let frames = self.log.stream_end(shard, Version(0)).await?;
            let Some(hold) = UnsettledHold::recover(shard, &frames, &undone)? else { continue };
            let corrupted = |message: &str| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, message.to_owned())
                .with_context("shard", shard.0.into()).with_context("version", hold.slots.held_at.0.into());
            let stamp = self.log.frame_stamp(shard, hold.slots.held_at).await?
                .ok_or_else(|| corrupted("The listed Held's frame is not on its stream in home's log"))?;
            let time = stamp.time.ok_or_else(|| corrupted("A Held's frame header carries no committed time"))?;
            let epoch = if shard == ShardId::HOME { home_epoch_at(&frames, hold.slots.held_at) } else { Some(stamp.epoch) };
            listed.push((shard, hold, epoch, time));
        }
        let folded = {
            let mut state = self.lock();
            if !state.registry.home_log {
                return Ok(());
            }
            for (shard, hold, held_epoch, time) in &listed {
                let seat = Self::seat_epoch(&state, *shard);
                // A `Held` under no epoch this home can name is relearned held, its slots released (X.4).
                let held_epoch = held_epoch.unwrap_or_else(|| seat.map_or(0, |seat| seat.wrapping_add(1)));
                if let Some(terminal_at) = state.xacts.relearn_held(*shard, hold, held_epoch, *time, seat)? {
                    state.outstanding.entry(*shard).or_default().insert(terminal_at);
                }
            }
            state.registry.home_log = false;
            // A round that does not fold keeps every grant refused (X.37.2).
            state.fold_round_if_complete()
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        folded
    }

    /// R87 X.37.5: `coordinator`'s V9′ answer, the grants it took for framed decisions whose `Xact` its stream does not hold,
    /// read after its in-flight settlement and sent before it registers. Kept until the round folds it with the holders'
    /// `Held`s (X.37.2). A coordinator this home does not await (a fresh home, or one already registered) has nothing to fold.
    /// Every listed holder is another shard, at slots around the decision `(v, v + 1)`, or the answer is `TOPOLOGY_INVALID`.
    pub(crate) fn undecided_grants(&self, coordinator: ShardId, grants: Vec<crate::UndecidedGrant>) -> Result<()> {
        for grant in &grants {
            let around = |slots: &rtdb_shard_proof::record::HolderSlots| slots.held_at.0 != 0 && slots.held_at < grant.v
                && grant.v.0.checked_add(1).is_some_and(|decision| slots.terminal_at.0 > decision);
            if grant.holders.iter().any(|(holder, slots)| *holder == coordinator || !around(slots)) {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                    "An undecided grant lists holders other than its coordinator, at slots around its decision")
                    .with_context("shard", coordinator.0.into()).with_context("version", grant.v.0.into()));
            }
        }
        let mut state = self.lock();
        if state.registry.awaiting.contains(&coordinator) {
            state.registry.undecided.insert(coordinator, grants);
        }
        Ok(())
    }

    /// Phase Q ends client intake but leaves the writer available for protocol work.
    pub(in crate::multi) fn quiesce_owner_intake(&self, owners: impl Iterator<Item = ShardId>) {
        let mut state = self.lock();
        for owner in owners {
            let intake = state.owner_intake.entry(owner).or_insert(OwnerIntake::Running(0));
            if let OwnerIntake::Running(round) = *intake {
                *intake = OwnerIntake::Quiescing(round);
            }
        }
    }

    /// Phase T transfers the lane's writer back to its caller.
    pub(in crate::multi) fn rest_owner_intake(&self, owner: ShardId) {
        self.lock().owner_intake.insert(owner, OwnerIntake::Resting);
    }

    /// A returned writer starts a new liveness window. Wake blocked takes once its lane is available.
    pub(in crate::multi) fn resume_owner_intake(&self, owner: ShardId) {
        let mut state = self.lock();
        if matches!(state.owner_intake.get(&owner), Some(OwnerIntake::Quiescing(_) | OwnerIntake::Resting)) {
            state.owner_intake_round = state.owner_intake_round.wrapping_add(1);
            let round = state.owner_intake_round;
            state.owner_intake.insert(owner, OwnerIntake::Running(round));
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
    }

    /// The shards, other than home, that write their own log and that an open cross-shard transaction waits on (X9 liveness,
    /// `XactLedger::waiting_on`) as `(shard, v)`.
    fn waited_on(&self) -> BTreeSet<(ShardId, Version, u64)> {
        let state = self.lock();
        state.xacts.waiting_on().into_iter()
            .filter(|(shard, _)| *shard != ShardId::HOME && state.meta.shard_placement().stream_of(*shard).is_some())
            .filter_map(|(shard, v)| match state.owner_intake.get(&shard) {
                Some(OwnerIntake::Resting) => None,
                Some(OwnerIntake::Running(round) | OwnerIntake::Quiescing(round)) => Some((shard, v, *round)),
                None => Some((shard, v, 0)),
            }).collect()
    }

    /// The bound on the X9 floor (SHARD-v2 §4 X9, §7): waits `detection` and answers the shards some open cross-shard
    /// transaction has waited on throughout it, an unacknowledged hold, an `Xact` not durable or a copy not landed. The
    /// caller fails each over (`fail_over_stalled`); the successor
    /// applies X6 before it serves, the copy lands, and the coordinator no longer needs to keep the decision. So a transaction closes within
    /// one detection interval plus the failover (the head CAS, the fence, the successor's start) of its participant's
    /// seat being lost. Nothing here decides an outcome: the installed end does (X7).
    pub async fn await_stalled(&self, detection: Duration) -> Vec<ShardId> {
        let before = self.waited_on();
        if before.is_empty() {
            return Vec::new();
        }
        tokio::time::sleep(detection).await;
        let after = self.waited_on();
        let stalled: BTreeSet<ShardId> = before.intersection(&after).map(|(shard, _, _)| *shard).collect();
        stalled.into_iter().collect()
    }

    /// The shards that have not registered this home's epoch, nor been failed over.
    pub fn unregistered(&self) -> Vec<ShardId> { self.lock().registry.awaiting() }

    /// R87 Z4. Before a loss reads the CUT-C inputs, every surviving seat must have reported to this Home.
    /// Ordinary grants still wait on the entire registration round.
    pub(in crate::multi) async fn await_loss_registration(&self, lost: &BTreeSet<ShardId>, detection: Duration) -> Result<()> {
        let awaiting = || {
            let state = self.lock();
            state.registry.awaiting_loss(lost, state.meta.shard_placement())
        };
        let mut changed = self.globals_committed.subscribe();
        let wait = async {
            while awaiting().is_some() {
                if changed.changed().await.is_err() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                        "Home stopped while a loss waited for registration evidence"));
                }
            }
            Ok(())
        };
        match tokio::time::timeout(detection, wait).await {
            Ok(settled) => settled,
            Err(_) => match awaiting() {
                None => Ok(()),
                Some(shard) => Err(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
                    "Loss preflight requires the owner's settled registration report")
                    .with_context("shard", shard.0.into())),
            },
        }
    }

    /// Waits for survivors and for evidence through every bar whose Keeper outcome is still needed.
    /// An unanswered bar is evidence-pending, while a missing ordinary survivor remains a refusal.
    pub(in crate::multi) async fn await_loss_roster_registration(
        &self, excluded: &BTreeSet<ShardId>, barred: &BTreeMap<ShardId, u64>, detection: Duration,
    ) -> Result<()> {
        let mut changed = self.globals_committed.subscribe();
        let wait = async {
            loop {
                let ready = {
                    let state = self.lock();
                    state.registry.awaiting_loss(excluded, state.meta.shard_placement()).is_none()
                        && barred.iter().all(|(shard, epoch)| {
                            state.registry.loss_evidence.get(shard).is_some_and(|(at, _)| at == epoch)
                        })
                };
                if ready || changed.changed().await.is_err() {
                    break;
                }
            }
        };
        let _ = tokio::time::timeout(detection, wait).await;
        self.await_loss_registration(excluded, Duration::ZERO).await
    }

    /// Waits at most `detection` for every shard to register this home's epoch (SHARD-v2 §7 step 4, after
    /// [`Home::beacon`]), and answers the shards that did not within it: the caller fails each over, whose successor
    /// registers ([`Home::successor_registered`]) before it accepts a grant. No grant is made meanwhile.
    pub async fn await_registration(self: &Arc<Self>, detection: Duration) -> Result<Vec<ShardId>> {
        let mut committed = self.globals_committed.subscribe();
        let wait = async {
            loop {
                if !self.lock().registry.holds() {
                    return Ok(());
                }
                if committed.changed().await.is_err() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while shards registered".to_owned()));
                }
            }
        };
        match tokio::time::timeout(detection, wait).await {
            Ok(done) => done.map(|()| Vec::new()),
            Err(_) => Ok(self.unregistered()),
        }
    }

    /// Records that `shard`'s successor registered: the Logkeeper head CAS that installed it completed, and its port is
    /// this home's. The beacon owed under the dead seat's epoch is refused by the successor's epoch, so it is released
    /// and a fresh one owed where the shard still lies below the old lease (V7).
    pub(crate) fn successor_registered(self: &Arc<Self>, shard: ShardId) -> Result<()> {
        let released: Vec<Version> = {
            let mut state = self.lock();
            let epoch = state.meta.shard_placement().epoch(shard);
            let mut released = Vec::new();
            let mut copies = Vec::new();
            if let Some(mail) = state.own.mail.get_mut(&shard) {
                mail.retain(|batch| {
                    // SHARD-v2 §4 X6, X9: a copy the dead seat was owed is owed again under the successor's epoch at once,
                    // not after the successor's port finds it refused: the X9 floor advances within the failover.
                    let stale = Some(batch.epoch) != epoch && batch.frames.iter()
                        .all(|frame| matches!(frame.record, Record::Beacon | Record::Shard(rtdb_shard_proof::record::ShardRecord::Copy { .. })));
                    if stale {
                        released.extend(batch.frames.iter().map(|frame| frame.version));
                        copies.extend(batch.frames.iter().map(|frame| frame.record.clone()));
                    }
                    !stale
                });
            }
            for record in &copies {
                state.xacts.refused(shard, record);
            }
            released
        };
        if !released.is_empty() {
            self.release(shard, &released);
        }
        {
            let mut state = self.lock();
            if state.own.unknown_through.contains_key(&shard) {
                self.owe_beacon(&mut state, shard)?;
            }
        }
        self.registered(shard);
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        Ok(())
    }
}

/// R87 X.37.2: the home epoch home's own stream was appended under at `held_at`: that of the newest `Lease` below it on the
/// stream ([`Home::relearn_home_log_helds`]). `None` where no lease lies below it.
fn home_epoch_at(frames: &[crate::CommittedFrame], held_at: Version) -> Option<u64> {
    frames.iter().filter(|frame| frame.version < held_at).filter_map(|frame| match &frame.record {
        Record::Shard(rtdb_shard_proof::record::ShardRecord::Lease { home_epoch, .. }) => Some(*home_epoch),
        _ => None,
    }).last()
}

impl HomeState {
    /// R87 X.37.2: once every owner answered this home's V9′ round (registered, or was failed over and its successor
    /// registered), folds the coordinators' listings with the holders' `Held`s into the ledger. Only then does home grant
    /// anything ([`Registry::holds`]). A round that does not fold (`LOG_CORRUPTED`, `xact-digest-mismatch`) grants nothing.
    pub(super) fn fold_round_if_complete(&mut self) -> Result<()> {
        if !self.registry.awaiting.is_empty() || self.registry.home_log || !self.registry.unfolded {
            return Ok(());
        }
        let discharged = self.xacts.fold_round(&self.registry.undecided)?;
        if !discharged.is_empty() {
            tracing::debug!(?discharged, "Home's V9′ round discharged never-held transactions");
        }
        self.registry.undecided.clear();
        self.registry.unfolded = false;
        Ok(())
    }

    pub(super) fn intake_closed(&self, shard: ShardId) -> bool {
        matches!(self.owner_intake.get(&shard), Some(OwnerIntake::Quiescing(_) | OwnerIntake::Resting))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn;
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_history::frame_header::FrameCoordinates;
    use rtdb_value::coord::WriterEpoch;

    #[tokio::test(start_paused = true)]
    async fn r87_resting_owner_restarts_the_xact_detection_interval() -> Result<()> {
        let owner = ShardId(1);
        let database = uuid::Uuid::from_u128(2);
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard: owner, database, capacity: 16 }, 1)?
            .fold_shard_record(&ShardRecord::Stream { shard: owner, database }, 2)?
            .fold_shard_record(&ShardRecord::Place {
                shard: owner, epoch: 1, seat: None, places: vec![PlaceRange::of_cells(1, 2)],
            }, 3)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(4)));
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(3), meta);
        let participants = BTreeSet::from([ShardId::HOME, owner]);
        home.lock().xacts.open(Version(10), [7; 32], ShardId::HOME, 7, participants)?;

        home.quiesce_owner_intake(std::iter::once(owner));
        let interval = Duration::from_secs(1);
        let mut detecting = std::pin::pin!(home.await_stalled(interval));
        assert!(futures::poll!(&mut detecting).is_pending());
        home.rest_owner_intake(owner);
        assert!(home.await_stalled(interval).await.is_empty());
        home.resume_owner_intake(owner);
        home.quiesce_owner_intake(std::iter::once(owner));
        assert!(detecting.await.is_empty());
        assert_eq!(home.await_stalled(interval).await, [owner]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn loss_roster_accepts_an_unmarked_held_through_the_bar_without_opening_the_seat() -> Result<()> {
        use crate::{HomeLog, LoggedFrame, multi::loss::xacts::preflight_owner_loss};
        use rtdb_shard_proof::record::{LossBatchOwner, LossDecision, LossRefutation};
        use rtdb_history::frame_header::FrameStream;

        let holder = ShardId(2);
        let lost = ShardId(1);
        let database = uuid::Uuid::from_u128(2);
        let successor = uuid::Uuid::from_u128(3);
        let batch = uuid::Uuid::from_u128(4);
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard: holder, database, capacity: 16 }, 1)?
            .fold_shard_record(&ShardRecord::Stream { shard: holder, database }, 2)?
            .fold_shard_record(&ShardRecord::Place {
                shard: holder, epoch: 1, seat: None, places: vec![PlaceRange::of_cells(1, 5)],
            }, 3)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(4)));
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(3), meta);
        home.lock().registry = Registry::seeded(BTreeSet::from([holder]));
        let owner_log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(10)));
        owner_log.append(vec![LoggedFrame::record(
            FrameCoordinates { offset: 9, ordinal: 0, stream: FrameStream::Shard {
                shard: std::num::NonZeroU32::new(holder.0).unwrap(), epoch: 1, home_epoch: 6,
            }},
            Record::Shard(ShardRecord::Held { hold: None,
                v: 20, coordinator: lost, coordinator_epoch: 1, transaction: [6; 32],
                terminal_at: 22, terminal_time: Timestamp(24),
            }),
        )]).await?;
        home.read_own_log(holder, owner_log);
        home.append_loss_roster(batch, vec![LossBatchOwner {
            shard: holder, epoch: 1, successor, keepers: vec![1, 2], statement: Vec::new(),
        }]).await?;
        home.bar_loss_owner(holder, 1, batch).await?;
        assert_eq!(home.loss_registration_evidence(holder, 1), None);

        home.register_owner_ranges(holder, Some(Version(19))).await?;
        assert_eq!(home.unregistered(), [holder]);
        let held = home.loss_registration_evidence(holder, 1).flatten().unwrap();
        assert_eq!(held.slots.held_at, Version(19));
        assert_eq!(held.slots.terminal_at, Version(22));
        home.record_loss_decision(batch, holder, LossDecision::Refuted(LossRefutation::Quorum)).await?;
        let cut = preflight_owner_loss(&BTreeSet::from([lost]), Version(27), None, None, [(holder, held)], [])?;
        assert_eq!(cut, Version(19));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn r87_loss_registration_requires_each_survivor_but_not_the_barred_lost_owner() -> Result<()> {
        let lost = ShardId(1);
        let survivor = ShardId(2);
        let mut meta = DbHead::genesis([1; 16]);
        for shard in [lost, survivor] {
            let database = uuid::Uuid::from_u128(u128::from(shard.0) + 1);
            let at = u64::from(shard.0) * 3;
            meta = meta.fold_shard_record(&ShardRecord::Prepare { shard, database, capacity: 16 }, at - 2)?
                .fold_shard_record(&ShardRecord::Stream { shard, database }, at - 1)?
                .fold_shard_record(&ShardRecord::Place {
                    shard, epoch: 1, seat: None, places: vec![PlaceRange::of_cells(at, u128::from(at) + 1)],
                }, at)?;
        }
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(7)));
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(6), meta);
        home.lock().registry = Registry::seeded(BTreeSet::from([lost, survivor]));
        let losing = BTreeSet::from([lost]);
        let missing = |shard: ShardId, error: Anomaly| {
            assert_eq!(error.code, crate::errors::OWNER_UNREACHABLE);
            assert_eq!(error.context.get("shard"), Some(&shard.0.into()));
        };
        missing(lost, home.await_loss_registration(&losing, Duration::ZERO).await.unwrap_err());
        home.bar_owner_epoch(lost, 1).await?;
        missing(survivor, home.await_loss_registration(&losing, Duration::ZERO).await.unwrap_err());
        missing(lost, home.await_loss_registration(&BTreeSet::new(), Duration::ZERO).await.unwrap_err());
        home.registered(survivor);
        home.await_loss_registration(&losing, Duration::ZERO).await?;
        assert_eq!(home.unregistered(), [lost]);
        Ok(())
    }

    /// Shell `resumed-home-relearns-slots` (R87 X.37.2, X.37.5), home's own answer: a resumed home relearns its own durable
    /// `Held` from its data stream, at its slots and at the time its frame header carries. Under the epoch of the `Lease` below
    /// it, still home's, the terminal slot stays outstanding; the round folds only after this answer and the owner's.
    /// UNRUN, guessed fixture: one append lays the lease and the `Held` at consecutive positions from 4.
    async fn resumed_home_with_own_held(home_epoch: u64, lease_epoch: u64) -> Result<Arc<Home>> {
        use rtdb_history::frame_header::FrameStream;
        let coordinator = ShardId(2);
        let database = uuid::Uuid::from_u128(2);
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard: coordinator, database, capacity: 16 }, 1)?
            .fold_shard_record(&ShardRecord::Stream { shard: coordinator, database }, 2)?
            .fold_shard_record(&ShardRecord::Place {
                shard: coordinator, epoch: 1, seat: None, places: vec![PlaceRange::of_cells(1, 5)],
            }, 3)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(4)));
        let lease = crate::LoggedFrame::record(
            FrameCoordinates { offset: 1, ordinal: 0, stream: FrameStream::Home },
            Record::Shard(ShardRecord::Lease { lease_v: 30, lease_t: 300, lease_r: 0, issued: Vec::new(), home_epoch: lease_epoch, tenure_from: None }),
        );
        let mut held = crate::LoggedFrame::record(
            FrameCoordinates { offset: 3, ordinal: 0, stream: FrameStream::Home },
            Record::Shard(ShardRecord::Held {
                hold: None, v: 12, coordinator, coordinator_epoch: 1, transaction: [4; 32], terminal_at: 15, terminal_time: Timestamp(215),
            }),
        );
        held.time = Some(Timestamp(208));
        crate::HomeLog::append(log.as_ref(), vec![lease, held]).await?;
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(home_epoch), Version(30), meta);
        home.lock().registry = Registry::seeded(BTreeSet::from([coordinator]));
        Ok(home)
    }

    #[tokio::test(start_paused = true)]
    async fn x37_a_resumed_home_relearns_its_own_held_slots_and_time_from_its_data_stream() -> Result<()> {
        let home = resumed_home_with_own_held(7, 7).await?;
        home.registered(ShardId(2));
        assert!(home.lock().registry.holds(), "the round waits for home's own answer");
        home.relearn_home_log_helds().await?;
        let state = home.lock();
        assert!(!state.registry.holds(), "the round folded once home's own answer was in");
        assert!(state.xacts.is_held(Version(12), ShardId::HOME));
        let slots = state.xacts.reserved(Version(12), ShardId::HOME).expect("the slots stay outstanding under home's epoch");
        assert_eq!((slots.versions.held_at, slots.versions.terminal_at), (Version(8), Version(15)));
        assert_eq!((slots.held_time, slots.terminal_time), (Timestamp(208), Timestamp(215)));
        assert!(state.outstanding.get(&ShardId::HOME).is_some_and(|outstanding| outstanding.contains(&Version(15))));
        Ok(())
    }

    /// Mutant "slots kept across a fence", home's side: a `Held` under an earlier home epoch is relearned held, its slots
    /// released (X.4).
    #[tokio::test(start_paused = true)]
    async fn x37_a_resumed_home_releases_its_own_held_slots_of_an_earlier_epoch() -> Result<()> {
        let home = resumed_home_with_own_held(8, 7).await?;
        home.relearn_home_log_helds().await?;
        let state = home.lock();
        assert!(state.xacts.is_held(Version(12), ShardId::HOME));
        assert_eq!(state.xacts.reserved(Version(12), ShardId::HOME), None);
        assert!(!state.outstanding.get(&ShardId::HOME).is_some_and(|outstanding| outstanding.contains(&Version(15))));
        Ok(())
    }
}
