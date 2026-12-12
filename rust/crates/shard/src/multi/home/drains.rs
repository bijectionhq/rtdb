//! Versionless A20-P intake for Home's placement records (R87 §2.10-E).
//!
//! Home's state lock owns both admission and the transition to a versioned gate.
//! A cancelled waiter withdraws only an unversioned request. An armed request
//! stays through an uncertain append until recovery settles its version.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::history::{DbHead, PlacedRange, ShardPlacement};
use rtdb_format::log_record::{Record, shard::{FlushedGiver, PlaceRange, ShardId, ShardRecord}};
use rtdb_typed::fence::FenceIncarnation;
use rtdb_value::{cell::{Cell, CellMask}, coord::Version, error::{Anomaly, Result}};

use tokio::time::Instant;

use super::{Home, PendingGlobal, Reach, colocation::ColocationMove, home_slot_held, loss, own};
use crate::multi::failover::driver::DETECTION_INTERVAL;
use crate::{AskEraseTurn, AwaitEraseTurn, ErasePlan, EraseTurnAnswer};

mod tickets;

fn next_sequence(seq: &mut u64) -> u64 {
    *seq = seq.checked_add(1).expect("Home arm sequence exhausted");
    *seq
}

fn drain_timed_out(shard: ShardId) -> Anomaly {
    Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
        "A placement operation could not settle its owner within the detection interval")
        .with_context("shard", shard.0.into())
}

#[derive(Default)]
pub(super) struct Drains {
    seq: u64,
    arms: BTreeMap<u64, Arm>,
    tickets: BTreeMap<ErasePlan, tickets::Ticket>,
}

struct Arm {
    receiver: ShardId,
    ranges: Vec<PlacedRange>,
    parties: BTreeSet<ShardId>,
    stage: Stage,
    flushing: BTreeSet<ShardId>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Requested,
    Admitted,
    Draining,
    Armed { version: Version, retained: bool },
}

impl Stage {
    fn blocks_xact(self) -> bool {
        matches!(self, Self::Draining | Self::Armed { .. })
    }
}

impl Drains {
    fn request(&mut self, receiver: ShardId, ranges: Vec<PlacedRange>, placement: &ShardPlacement) -> u64 {
        let seq = next_sequence(&mut self.seq);
        let mut arm = Arm { receiver, ranges, parties: BTreeSet::new(), stage: Stage::Requested, flushing: BTreeSet::new() };
        arm.update_parties(placement);
        self.arms.insert(seq, arm);
        self.refresh(placement, Instant::now());
        seq
    }

    pub(super) fn any_draining_or_armed(&self) -> bool {
        self.arms.values().any(|arm| arm.stage.blocks_xact())
    }

    pub(super) fn flushing_giver(&self, shard: ShardId) -> bool {
        self.arms.values().any(|arm| arm.stage.blocks_xact() && arm.flushing.contains(&shard))
    }

    pub(super) fn blocks_xact(&self, participants: &BTreeSet<ShardId>) -> bool {
        self.arms.values().any(|arm| arm.stage.blocks_xact() && !arm.parties.is_disjoint(participants))
    }

    pub(super) fn settle(&mut self, version: Version) {
        self.arms.retain(|_, arm| match arm.stage {
            Stage::Armed { version: armed, retained } if armed == version => {
                arm.stage = Stage::Admitted;
                retained
            }
            _ => true,
        });
    }

}

impl Arm {
    fn update_parties(&mut self, placement: &ShardPlacement) {
        self.parties = BTreeSet::from([ShardId::HOME, self.receiver]);
        self.parties.extend(self.ranges.iter().flat_map(|range| placement.range_owners(range)));
    }
}

struct PendingArm {
    home: Arc<Home>,
    seq: u64,
}

impl Drop for PendingArm {
    fn drop(&mut self) {
        let mut state = self.home.lock();
        if let Some(arm) = state.drains.arms.get_mut(&self.seq) {
            if let Stage::Armed { retained, .. } = &mut arm.stage {
                *retained = false;
                return;
            }
            state.drains.arms.remove(&self.seq);
            state.refresh_erase_turns();
            self.home.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
    }
}

pub(super) fn is_topology_record(record: &Record) -> bool {
    matches!(record, Record::Shard(ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. } | ShardRecord::Stream { .. }))
}

pub(super) fn tenancy_incarnation(meta: &DbHead) -> FenceIncarnation {
    FenceIncarnation {
        marker: Version(meta.shard_placement().mark_fold_state().incarnation().marker_version),
        ..meta.fence_incarnation()
    }
}

fn require_tenancy_boundaries(meta: &DbHead, cut: Version, record: &Record) -> Result<()> {
    let Record::Shard(ShardRecord::Place { places, shard, .. } | ShardRecord::FlushedPlace { places, shard, .. }) = record else { return Ok(()) };
    let placement = meta.shard_placement();
    let incarnation = tenancy_incarnation(meta);
    let moved = CellMask::of(places.iter().filter_map(|range| PlacedRange::from(range).cells()));
    for boundary in moved.runs().iter().flat_map(|run| std::iter::once(run.start).chain(run.end)) {
        let coordinate = boundary as u32;
        if coordinate == 0 { continue; }
        let prefix = ((boundary >> 32) as u32).to_be_bytes();
        let inside_seat = meta.tenancies_at(prefix, cut)
            .filter_map(|(_, state)| state.covering(coordinate))
            .any(|span| span.range.start() < coordinate && span.is_seated(incarnation));
        if !inside_seat {
            continue;
        }
        let left = Cell::At(boundary - 1);
        let right = Cell::At(boundary);
        let before = |cell| placement.owner(cell).shard;
        let after = |cell| if moved.holds(cell) { *shard } else { before(cell) };
        if after(left) != after(right) && (before(left) != after(left) || before(right) != after(right)) {
            return Err(Anomaly::from_code(crate::errors::TENANCY_CUT,
                "The placement move would cut a seated tenancy span").with_context("cell", boundary.into()));
        }
    }
    Ok(())
}

impl Home {
    /// Commits a stream attachment or detachment through the same drain as a Place.
    pub(crate) async fn change_stream(self: &Arc<Self>, shard: ShardId, database: uuid::Uuid) -> Result<crate::Bound> {
        self.begin_placement(Record::Shard(ShardRecord::Stream { shard, database })).await?.commit().await
    }

    /// Takes a ticket from the same sequence as scoped erases, before borrowing a writer.
    pub(crate) fn request_placement(self: &Arc<Self>, receiver: ShardId, places: Vec<PlaceRange>) -> PlacementRequest {
        let mut state = self.lock();
        let placement = state.meta.shard_placement().clone();
        let seq = state.drains.request(receiver, places.iter().map(PlacedRange::from).collect(), &placement);
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        PlacementRequest { pending: PendingArm { home: Arc::clone(self), seq }, receiver, places }
    }

    #[cfg(test)]
    pub(crate) fn placement_request_count(&self) -> usize {
        self.lock().drains.arms.len()
    }

    #[cfg(test)]
    pub(crate) fn erase_turn_status(&self, run: ErasePlan) -> Option<EraseTurnAnswer> {
        self.lock().drains.erase_turn_status(run)
    }

    pub(crate) fn placement_requested(&self) -> bool {
        let state = self.lock();
        !state.drains.arms.is_empty() || state.meta.shard_placement().flushed_places().next().is_some()
    }

    /// Requests a versionless drain and takes the version only after its parties are quiescent.
    pub(in crate::multi) async fn begin_placement(self: &Arc<Self>, record: Record) -> Result<PendingGlobal> {
        let (receiver, places) = match &record {
            Record::Shard(ShardRecord::Place { places, shard, .. }) => (*shard, places.clone()),
            Record::Shard(ShardRecord::Stream { shard, .. }) => (*shard, Vec::new()),
            _ => return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A placement arm requires Place or Stream")),
        };
        let arm = self.request_placement(receiver, places).admit().await?;
        arm.begin(record, None).await
    }
}

pub(crate) struct PlacementRequest {
    pending: PendingArm,
    receiver: ShardId,
    places: Vec<PlaceRange>,
}

impl PlacementRequest {
    pub(crate) async fn admit(self) -> Result<PlacementArm> {
        let PendingArm { home, seq } = &self.pending;
        let mut committed = home.globals_committed.subscribe();
        let deadline = Instant::now() + DETECTION_INTERVAL;
        loop {
            let expiry = {
                let mut state = home.lock();
                if state.meta.shard_placement().flushed_places().next().is_some() {
                    return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "The preceding closing Place is awaiting adoption"));
                }
                state.refresh_erase_turns();
                if state.drains.arms.first_key_value().is_some_and(|(first, _)| first == seq)
                    && state.drains.can_drain(*seq)
                {
                    state.drains.arms.get_mut(seq).expect("the FIFO head is registered").stage = Stage::Admitted;
                    break;
                }
                if Instant::now() >= deadline {
                    let blocked = state.drains.arms.first_key_value()
                        .filter(|(first, _)| *first != seq).map(|(_, arm)| arm.receiver)
                        .or_else(|| state.drains.preceding_erase(*seq)).unwrap_or(self.receiver);
                    return Err(drain_timed_out(blocked));
                }
                state.drains.next_expiry()
            };
            tokio::select! {
                changed = committed.changed() => if changed.is_err() { return Err(home_slot_held()); },
                () = tokio::time::sleep_until(expiry.map_or(deadline, |expiry| expiry.min(deadline))) => {},
            }
        }
        Ok(PlacementArm { request: self })
    }
}

/// A granted FIFO position. It keeps its priority across stream preparation and
/// adoption, while each topology record drains and takes a version separately.
pub(crate) struct PlacementArm {
    request: PlacementRequest,
}

impl PlacementArm {
    pub(crate) fn belongs_to(&self, home: &Arc<Home>) -> bool {
        Arc::ptr_eq(&self.request.pending.home, home)
    }

    pub(crate) fn places(&self) -> &[PlaceRange] {
        &self.request.places
    }

    /// Refuse a split across a seat before preparing the receiver. The ordered drain checks again.
    pub(crate) fn require_tenancy_split(&self) -> Result<()> {
        let state = self.request.pending.home.lock();
        let record = Record::Shard(ShardRecord::Place {
            places: self.request.places.clone(), shard: self.request.receiver, epoch: 1, seat: None,
        });
        require_tenancy_boundaries(&state.meta, state.sequencer.last(), &record)
    }

    pub(crate) async fn place(&self, epoch: u64, seat: Option<String>) -> Result<crate::Bound> {
        let home = &self.request.pending.home;
        home.admit_shard_schemas().await?;
        self.begin(Record::Shard(ShardRecord::Place {
            places: self.request.places.clone(), shard: self.request.receiver, epoch, seat,
        }), None).await?.commit().await
    }

    pub(crate) async fn change_stream(&self, shard: ShardId, database: uuid::Uuid) -> Result<crate::Bound> {
        let PendingArm { home, seq } = &self.request.pending;
        if !home.lock().drains.arms[seq].parties.contains(&shard) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A stream change must belong to its placement arm"));
        }
        self.begin(Record::Shard(ShardRecord::Stream { shard, database }), None).await?.commit().await
    }

    /// Starts the versionless drain with lanes running so their previously granted work can settle.
    pub(in crate::multi) async fn drain_for_colocation(&self, movement: &ColocationMove) -> Result<Version> {
        let PendingArm { home, seq } = &self.request.pending;
        let mut committed = home.globals_committed.subscribe();
        let deadline = Instant::now() + DETECTION_INTERVAL;
        loop {
            {
                let mut state = home.lock();
                state.require_current_colocation(movement)?;
                let arm = state.drains.arms.get_mut(seq).expect("the colocation arm is registered");
                arm.flushing = movement.givers.keys().copied().collect();
                arm.stage = Stage::Draining;
                let parties = arm.parties.clone();
                let through = state.sequencer.last();
                if !state.xacts.holds_drain(&parties)
                    && parties.iter().all(|&party| Home::complete_in(&state, party, through))
                {
                    return Ok(through);
                }
                if Instant::now() >= deadline {
                    let blocked = state.xacts.placement_blocker(&parties)
                        .or_else(|| parties.iter().copied().find(|&party| !Home::complete_in(&state, party, through)))
                        .unwrap_or(self.request.receiver);
                    return Err(drain_timed_out(blocked));
                }
            }
            tokio::select! {
                changed = committed.changed() => if changed.is_err() { return Err(home_slot_held()); },
                () = tokio::time::sleep_until(deadline) => {},
            }
        }
    }

    pub(in crate::multi) async fn close_colocation(&self, movement: &ColocationMove, givers: Vec<FlushedGiver>) -> Result<crate::Bound> {
        self.begin(movement.record(givers), Some(movement)).await?.commit().await
    }

    async fn begin(&self, record: Record, colocation: Option<&ColocationMove>) -> Result<PendingGlobal> {
        let PendingArm { home, seq } = &self.request.pending;
        let mut committed = home.globals_committed.subscribe();
        let deadline = Instant::now() + DETECTION_INTERVAL;
        loop {
            let begun = 'arm: {
                let mut state = home.lock();
                let arm = state.drains.arms.get_mut(seq).expect("the placement arm is registered");
                match arm.stage {
                    Stage::Admitted => arm.stage = Stage::Draining,
                    Stage::Draining => {}
                    Stage::Requested | Stage::Armed { .. } => {
                        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                            "A topology record requires the admitted arm and a settled previous record"));
                    }
                }
                let parties = arm.parties.clone();
                if let Some(shard) = state.xacts.unreachable_for_drain(&parties, &state.unreachable) {
                    return Err(loss::unreachable(shard));
                }
                if Instant::now() >= deadline && let Some(shard) = state.xacts.placement_blocker(&parties) {
                    return Err(drain_timed_out(shard));
                }
                if state.xacts.holds_drain(&parties) {
                    break 'arm None;
                }
                require_tenancy_boundaries(&state.meta, state.sequencer.last(), &record)?;
                if let Some(movement) = colocation {
                    state.require_current_colocation(movement)?;
                }

                if let Record::Shard(ShardRecord::FlushedPlace { givers, .. }) = &record {
                    let through = state.sequencer.last();
                    for giver in givers {
                        let head = state.streams.get(&giver.shard).copied().unwrap_or(Version(0));
                        let published = if giver.shard == ShardId::HOME { Version(giver.frontier.0.saturating_add(1)) } else { giver.frontier };
                        if head > published || !Home::complete_in(&state, giver.shard, through)
                            || (giver.shard != ShardId::HOME && !state.root_covers(giver.shard, through))
                        {
                            return Err(Anomaly::from_code(crate::errors::GIVER_INCOMPLETE,
                                "The closing Place needs a durable root covering each drained giver"));
                        }
                    }
                }

                // V6′ gates the moving owners after allocation. Home stays a drain party
                // through settlement while its plain stream may continue taking grants.
                let reach = Reach::Shards(parties.into_iter().filter(|party| *party != ShardId::HOME).collect());
                let begun = home.take_global(&mut state, record.clone(), rtdb_history::Entry::default(), Some(reach));
                match begun {
                    Ok(pending_global) => {
                        state.drains.arms.get_mut(seq).expect("the placement arm is registered").stage =
                            Stage::Armed { version: pending_global.version(), retained: true };
                        Some(Ok(pending_global))
                    }
                    Err(error) if own::is_lease_due(&error) => {
                        if Instant::now() >= deadline {
                            return Err(drain_timed_out(ShardId::HOME));
                        }
                        None
                    }
                    Err(error) => Some(Err(error)),
                }
            };
            if let Some(begun) = begun {
                return begun;
            }
            tokio::select! {
                changed = committed.changed() => if changed.is_err() { return Err(home_slot_held()); },
                () = tokio::time::sleep_until(deadline) => {},
            }
        }
    }
}

impl super::HomeState {
    pub(super) fn refresh_erase_turns(&mut self) {
        let xacts = &self.xacts;
        self.drains.observe_erase_ends(|version| xacts.end(version));
        self.drains.refresh(self.meta.shard_placement(), Instant::now());
    }
}

impl Home {
    /// Whether `ticket` of the coordinator `(shard, epoch)` holds a live turn or grant at Home's current epoch (§2.10-H.2.5): the
    /// `HoldFenceClose` due's judgment of a hold instance below `Granted`, read under Home's lock from the in-memory table alone.
    pub(crate) fn erase_ticket_live(&self, coordinator: (rtdb_format::log_record::shard::ShardId, u64), ticket: (u64, u64)) -> bool {
        let mut state = self.lock();
        if state.sequencer.home_epoch().0 != ticket.0 {
            return false;
        }
        state.refresh_erase_turns();
        state.drains.erase_ticket_live(coordinator, ticket)
    }

    /// Registers or rejoins the soft ticket for this coordinator and plan.
    pub fn ask_erase_turn(&self, mut ask: AskEraseTurn) -> Result<EraseTurnAnswer> {
        let mut state = self.lock();
        ask.home_epoch = state.sequencer.home_epoch();
        if !Self::current(&state, &state.meta, ask.run.coordinator, ask.coordinator_epoch, ask.home_epoch) {
            return Err(crate::stale("An erase turn requires the current coordinator seat"));
        }
        state.check_not_restoring()?;
        if state.registry.holds() {
            return Ok(EraseTurnAnswer::AskAgain);
        }
        if !state.meta.shard_placement().scopes_erasure() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "An erase ticket requires a placed database"));
        }
        state.refresh_erase_turns();
        let placement = state.meta.shard_placement().clone();
        let answer = state.drains.ask_erase(ask, &placement, Instant::now());
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        Ok(answer)
    }

    /// A status call without a turn is immediate so the coordinator can take its next writer job.
    /// A renewal waits briefly when that exact turn has since parked.
    pub async fn await_erase_turn(&self, ask: AwaitEraseTurn) -> EraseTurnAnswer {
        let mut committed = self.globals_committed.subscribe();
        let poll_until = Instant::now() + tickets::RENEWAL / 3;
        loop {
            let answer = {
                let mut state = self.lock();
                state.refresh_erase_turns();
                let placement = state.meta.shard_placement().clone();
                state.drains.poll_erase(ask, &placement, Instant::now())
            };
            if ask.k_seen.is_none() || !matches!(answer, EraseTurnAnswer::Parked(_)) || Instant::now() >= poll_until {
                return answer;
            }
            tokio::select! {
                changed = committed.changed() => if changed.is_err() { return EraseTurnAnswer::AskAgain; },
                () = tokio::time::sleep_until(poll_until) => {},
            }
        }
    }

    pub fn withdraw_erase_turn(&self, ask: AwaitEraseTurn) {
        let mut state = self.lock();
        state.drains.withdraw_erase(ask);
        state.refresh_erase_turns();
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{catalog::roots::host_inventory, history::TenancyEdits};
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_typed::tenancy::{SeatEdit, TenancySeat};
    use rtdb_value::{cell::KeyHashRange, coord::{Cut, TimedCut}, place::{FamilyId, FamilyKey}, timestamp::Timestamp};

    #[tokio::test(start_paused = true)]
    async fn r87_placement_drain_times_out_before_taking_a_version() -> Result<()> {
        use logkeeper_contract::Lsn;
        use rtdb_history::frame_header::FrameCoordinates;
        use rtdb_value::coord::WriterEpoch;

        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(1)));
        let home = Home::new(log.clone(), FrameCoordinates::default(), WriterEpoch(7), Version(20), DbHead::genesis([1; 16]));
        let coordinator = ShardId(1);
        let holder = ShardId(2);
        home.lock().xacts.open(Version(10), [3; 32], coordinator, 1, [coordinator, holder].into(), BTreeSet::new())?;
        let started = Instant::now();
        let Err(refusal) = home.begin_placement(Record::Shard(ShardRecord::Stream { shard: coordinator, database: uuid::Uuid::nil() })).await
        else { panic!("A silent holder must eventually yield the placement drain") };
        assert_eq!(refusal.code, crate::errors::OWNER_UNREACHABLE);
        assert_eq!(refusal.context.get("shard"), Some(&holder.0.into()));
        assert!(started.elapsed() >= DETECTION_INTERVAL);
        assert_eq!(home.lock().sequencer.last(), Version(20));
        assert_eq!(home.placement_request_count(), 0);
        assert!(log.frames().is_empty());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn r87_placement_fifo_timeout_withdraws_only_the_waiter() -> Result<()> {
        use logkeeper_contract::Lsn;
        use rtdb_history::frame_header::FrameCoordinates;
        use rtdb_value::coord::WriterEpoch;

        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(1)));
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(20), DbHead::genesis([1; 16]));
        let first = home.request_placement(ShardId(1), Vec::new()).admit().await?;
        let Err(refusal) = home.request_placement(ShardId(2), Vec::new()).admit().await
        else { panic!("A FIFO waiter must yield behind a stalled head") };
        assert_eq!(refusal.code, crate::errors::OWNER_UNREACHABLE);
        assert_eq!(refusal.context.get("shard"), Some(&1u32.into()));
        assert_eq!(home.placement_request_count(), 1);
        drop(first);
        let _retry = home.request_placement(ShardId(2), Vec::new()).admit().await?;
        Ok(())
    }

    #[test]
    fn a_placement_boundary_cannot_cut_a_seated_span() -> Result<()> {
        let database = [1; 16];
        let inventory = host_inventory();
        let genesis = DbHead::genesis(database);
        let base = genesis.admit_schemas(genesis.admitted_schemas().lazy_admissions(&inventory)?.unwrap(), &inventory)?
            .advance(TimedCut { basis: Cut::new(database, 1), system_time: Timestamp(10) })?;
        let edit = SeatEdit {
            replaced: vec![], vacate: vec![], decision: [3; 32],
            seats: vec![TenancySeat {
                range: KeyHashRange::new(10, 20).unwrap(), participant: [2; 32], claims_required: true,
            }],
        };
        let mut abutting = edit.clone();
        abutting.seats[0].range = KeyHashRange::new(15, 20).unwrap();
        let edits = TenancyEdits::new(base.fence_incarnation(), [
            (FamilyKey { prefix: [0; 4], family: FamilyId([0; 32]) }, abutting),
            (FamilyKey { prefix: [0; 4], family: FamilyId([1; 32]) }, edit),
        ].into()).unwrap();
        let held = base.with_home_tenancy_edits(&edits)?;
        let placement = |start: u64, end: u64, shard| Record::Shard(ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }],
            shard: ShardId(shard), epoch: 1, seat: None,
        });
        let cut = |head, start, end, shard| require_tenancy_boundaries(head, Version(2), &placement(start, end, shard));
        assert_eq!(cut(&held, 7, 15, 1).unwrap_err().code, crate::errors::TENANCY_CUT);
        assert!(cut(&held, 7, 10, 1).is_ok());
        assert!(cut(&held, 7, 20, 1).is_ok());
        assert!(cut(&base, 7, 15, 1).is_ok());

        let Record::Shard(forced) = placement(15, 20, 1) else { unreachable!() };
        let straddling = held.fold_shard_record(&forced, 2)?;
        assert!(cut(&straddling, 10, 15, 1).is_ok());
        assert!(cut(&straddling, 15, 20, 1).is_ok());
        assert_eq!(cut(&straddling, 15, 20, 2).unwrap_err().code, crate::errors::TENANCY_CUT);
        Ok(())
    }
}
