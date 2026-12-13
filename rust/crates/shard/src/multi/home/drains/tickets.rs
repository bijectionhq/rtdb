use crate::write::placement::PlacementFold;
use crate::shard_placement::ShardPlacement;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rtdb_fold_persisted::history::{PlacedRange};
use rtdb_format::log_record::shard::{ShardId, TURN_CAP};
use rtdb_value::{coord::{Version, WriterEpoch}, id::Place, unit_digest::UnitAnchorKey};
use tokio::time::Instant;

use super::{Arm, Drains, Stage};
use crate::{AskEraseTurn, AwaitEraseTurn, ErasePlan, EraseTicket, EraseTurn, EraseTurnAnswer, XactEnd};

pub(super) const RENEWAL: Duration = Duration::from_millis(500);
const TURNS_PER_SEQUENCE: u8 = 3;

pub(super) struct Ticket {
    id: EraseTicket,
    first_sequence: u64,
    epoch: u64,
    units: Vec<UnitAnchorKey>,
    places: BTreeSet<Place>,
    reserved: BTreeSet<ShardId>,
    /// The virtual party `HOLD(lineage)` (§2.10-H.15.3): hold erases of the family hold a turn one at a time, in FIFO order.
    holds: bool,
    turns: u8,
    k: u64,
    state: TicketState,
}

#[derive(Clone, Copy)]
enum TicketState {
    Parked,
    Turn { started: Instant, renewed: Instant },
    Granted(Version),
}

impl Ticket {
    fn answer(&self) -> EraseTurnAnswer {
        match self.state {
            TicketState::Parked => EraseTurnAnswer::Parked(self.id),
            TicketState::Turn { .. } => EraseTurnAnswer::Turn(EraseTurn { ticket: self.id, k: self.k }),
            TicketState::Granted(_) => EraseTurnAnswer::Granted(self.id),
        }
    }

    fn expire_at(&self) -> Option<Instant> {
        match self.state {
            TicketState::Turn { started, renewed } => Some((started + TURN_CAP).min(renewed + RENEWAL)),
            TicketState::Parked | TicketState::Granted(_) => None,
        }
    }

    fn start_turn(&mut self, now: Instant) {
        self.turns += 1;
        self.k = self.k.checked_add(1).expect("erase turn sequence exhausted");
        self.state = TicketState::Turn { started: now, renewed: now };
    }

    fn stop_turn(&mut self, sequence: &mut u64) {
        self.state = TicketState::Parked;
        if self.turns == TURNS_PER_SEQUENCE {
            requeue(self, sequence);
        }
    }

    fn renew(&mut self, turn: EraseTurn, now: Instant) -> bool {
        if self.id != turn.ticket || self.k != turn.k {
            return false;
        }
        let TicketState::Turn { renewed, .. } = &mut self.state else {
            return false;
        };
        *renewed = now;
        true
    }

    fn grow(&mut self, placement: &ShardPlacement, arms: &BTreeMap<u64, Arm>) {
        self.reserved.extend(self.units.iter().map(|unit| placement.owner(unit.cell()).shard));
        self.reserved.extend(self.places.iter().flat_map(|place| placement.owner_shards(*place)));
        self.reserved.extend(placement.first_split_incomplete().then_some(ShardId::HOME));
        for arm in arms.values() {
            if arm.ranges.iter().any(|range| self.covers(range)) {
                self.reserved.insert(arm.receiver);
            }
        }
    }

    fn covers(&self, range: &PlacedRange) -> bool {
        self.units.iter().any(|unit| range.holds(unit.cell())) || self.places.iter().any(|place| match place {
            Place::Home => *range == PlacedRange::Home,
            Place::At(prefix) => {
                let start = u64::from(u32::from_be_bytes(*prefix)) << 32;
                range.overlaps(&PlacedRange::of_cells(start, u128::from(start) + (1 << 32)))
            }
        })
    }

    fn eligible(&self, arms: &BTreeMap<u64, Arm>) -> bool {
        arms.iter().all(|(seq, arm)| {
            (arm.stage == Stage::Requested && *seq >= self.id.seq) || self.reserved.is_disjoint(&arm.parties)
        })
    }
}

fn requeue(ticket: &mut Ticket, sequence: &mut u64) {
    ticket.id.seq = super::next_sequence(sequence);
    ticket.turns = 0;
    tracing::info!(seq = ticket.id.seq, "erase-reparked");
}

impl Drains {
    #[cfg(test)]
    pub(in crate::multi) fn erase_turn_status(&self, run: ErasePlan) -> Option<EraseTurnAnswer> {
        self.tickets.get(&run).map(Ticket::answer)
    }

    pub(super) fn refresh(&mut self, placement: &ShardPlacement, now: Instant) {
        let sequence = &mut self.seq;
        self.tickets.retain(|plan, ticket| {
            if plan.coordinator != ShardId::HOME && placement.epoch(plan.coordinator) != Some(ticket.epoch) {
                return false;
            }
            if let TicketState::Turn { renewed, .. } = ticket.state && now >= renewed + RENEWAL {
                if ticket.turns < TURNS_PER_SEQUENCE {
                    return false;
                }
                ticket.stop_turn(sequence);
            }
            true
        });
        for arm in self.arms.values_mut().filter(|arm| arm.stage == Stage::Requested) {
            arm.update_parties(placement);
        }
        for ticket in self.tickets.values_mut() {
            ticket.grow(placement, &self.arms);
            if let TicketState::Turn { started, .. } = ticket.state {
                if now >= started + TURN_CAP {
                    ticket.state = TicketState::Parked;
                    requeue(ticket, &mut self.seq);
                } else if !ticket.eligible(&self.arms) {
                    ticket.stop_turn(&mut self.seq);
                }
            }
        }
        // HOLD(lineage) (§2.10-H.15.3): a hold ticket starts a turn only while no other hold ticket holds one, and only the
        // eldest waiting hold ticket starts.
        let mut hold_taken = self.tickets.values().any(|ticket| ticket.holds && !matches!(ticket.state, TicketState::Parked));
        let eldest_hold = self.tickets.iter()
            .filter(|(_, ticket)| ticket.holds && matches!(ticket.state, TicketState::Parked) && ticket.eligible(&self.arms))
            .min_by_key(|(_, ticket)| ticket.id.seq).map(|(plan, _)| *plan);
        for (plan, ticket) in self.tickets.iter_mut() {
            if matches!(ticket.state, TicketState::Parked) && ticket.eligible(&self.arms) {
                if ticket.holds && (hold_taken || eldest_hold != Some(*plan)) {
                    continue;
                }
                hold_taken |= ticket.holds;
                ticket.start_turn(now);
            }
        }
    }

    /// Whether `ticket` of the coordinator `(shard, epoch)` holds a live turn or a grant (§2.10-H.2.5): the only tickets a
    /// standing hold instance below `Granted` may belong to. Read under Home's lock, from the in-memory table alone.
    pub(in crate::multi) fn erase_ticket_live(&self, coordinator: (ShardId, u64), ticket: (u64, u64)) -> bool {
        self.tickets.iter().any(|(plan, held)| {
            plan.coordinator == coordinator.0 && held.epoch == coordinator.1
                && held.id.home_epoch.0 == ticket.0 && held.id.seq == ticket.1
                && matches!(held.state, TicketState::Turn { .. } | TicketState::Granted(_))
        })
    }

    pub(super) fn can_drain(&self, seq: u64) -> bool {
        self.arms.contains_key(&seq) && self.preceding_erase(seq).is_none()
    }

    pub(super) fn preceding_erase(&self, seq: u64) -> Option<ShardId> {
        let arm = self.arms.get(&seq).filter(|arm| arm.stage == Stage::Requested)?;
        self.tickets.iter().filter(|(_, ticket)| ticket.id.seq < seq && !ticket.reserved.is_disjoint(&arm.parties))
            .min_by_key(|(_, ticket)| ticket.id.seq).map(|(plan, _)| plan.coordinator)
    }

    pub(super) fn next_expiry(&self) -> Option<Instant> {
        self.tickets.values().filter_map(Ticket::expire_at).min()
    }

    pub(in crate::multi) fn ask_erase(&mut self, ask: AskEraseTurn, placement: &ShardPlacement, now: Instant) -> EraseTurnAnswer {
        self.refresh(placement, now);
        let sequence = &mut self.seq;
        let ticket = self.tickets.entry(ask.run).or_insert_with(|| {
            let seq = super::next_sequence(sequence);
            Ticket {
                id: EraseTicket { home_epoch: ask.home_epoch, seq }, first_sequence: seq,
                epoch: ask.coordinator_epoch, units: ask.units.clone(), places: BTreeSet::new(),
                reserved: BTreeSet::from([ask.run.coordinator]), holds: ask.holds, turns: 0, k: 0, state: TicketState::Parked,
            }
        });
        if ticket.epoch != ask.coordinator_epoch || ticket.units != ask.units {
            return EraseTurnAnswer::AskAgain;
        }
        ticket.holds |= ask.holds;
        ticket.places.extend(ask.places_hint);
        ticket.reserved.extend(ask.participants);
        self.refresh(placement, now);
        self.tickets[&ask.run].answer()
    }

    pub(in crate::multi) fn poll_erase(&mut self, ask: AwaitEraseTurn, placement: &ShardPlacement, now: Instant) -> EraseTurnAnswer {
        self.refresh(placement, now);
        let Some(ticket) = self.tickets.get_mut(&ask.run).filter(|ticket| {
            ticket.epoch == ask.coordinator_epoch && ticket.id.home_epoch == ask.ticket.home_epoch
        }) else {
            return EraseTurnAnswer::AskAgain;
        };
        if let Some(k) = ask.k_seen {
            ticket.renew(EraseTurn { ticket: ask.ticket, k }, now);
        }
        ticket.answer()
    }

    pub(in crate::multi) fn withdraw_erase(&mut self, ask: AwaitEraseTurn) {
        if self.tickets.get(&ask.run).is_some_and(|ticket| {
            ticket.epoch == ask.coordinator_epoch && ticket.id.home_epoch == ask.ticket.home_epoch
                && (ticket.first_sequence..=ticket.id.seq).contains(&ask.ticket.seq)
        }) {
            self.tickets.remove(&ask.run);
        }
    }

    pub(in crate::multi) fn check_erase(
        &mut self, ask: AwaitEraseTurn, parties: &BTreeSet<ShardId>, places: Option<&BTreeSet<Place>>,
        placement: &ShardPlacement, now: Instant,
    ) -> EraseTurnAnswer {
        let answer = self.poll_erase(ask, placement, now);
        let Some(k) = ask.k_seen else { return answer };
        if answer != EraseTurnAnswer::Turn(EraseTurn { ticket: ask.ticket, k }) {
            return answer;
        }
        let ticket = self.tickets.get_mut(&ask.run).expect("a current turn identifies a ticket");
        ticket.reserved.extend(parties);
        if let Some(places) = places {
            ticket.places.extend(places);
        }
        self.refresh(placement, now);
        self.tickets[&ask.run].answer()
    }

    pub(in crate::multi) fn grant_erase(&mut self, run: ErasePlan, version: Version) {
        let ticket = self.tickets.get_mut(&run).expect("a scoped grant holds its turn");
        debug_assert!(matches!(ticket.state, TicketState::Turn { .. }));
        ticket.state = TicketState::Granted(version);
    }

    pub(in crate::multi) fn observe_erase_ends(&mut self, end: impl Fn(Version) -> Option<XactEnd>) {
        let sequence = &mut self.seq;
        self.tickets.retain(|_, ticket| {
            if let TicketState::Granted(v) = ticket.state {
                match end(v) {
                    Some(XactEnd::Commit) => return false,
                    Some(XactEnd::Refuse | XactEnd::Void) => ticket.stop_turn(sequence),
                    None => {}
                }
            }
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_value::unit_digest::UnitDigest;

    const COORDINATOR: ShardId = ShardId(1);
    const RECEIVER: ShardId = ShardId(2);
    const HOME_EPOCH: WriterEpoch = WriterEpoch(7);

    fn placement() -> ShardPlacement {
        ShardPlacement::default().fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::of_cells(1, 100)], shard: COORDINATOR, epoch: 1, seat: None,
        }, 1).unwrap()
    }

    fn ask() -> AskEraseTurn {
        AskEraseTurn {
            run: ErasePlan { coordinator: COORDINATOR, plan: [7; 32] }, coordinator_epoch: 1, home_epoch: HOME_EPOCH,
            units: vec![UnitAnchorKey::from_parts(50, UnitDigest([3; 32]))],
            places_hint: BTreeSet::new(), participants: BTreeSet::from([COORDINATOR]), holds: false,
        }
    }

    fn hold_ask(plan: u8, seq_units: u64) -> AskEraseTurn {
        AskEraseTurn {
            run: ErasePlan { coordinator: COORDINATOR, plan: [plan; 32] }, units: vec![UnitAnchorKey::from_parts(seq_units, UnitDigest([plan; 32]))],
            holds: true, ..ask()
        }
    }

    /// §2.10-H.15.3 (unrun): hold erases of one family never hold a turn at once; they are served FIFO, a plain erase beside
    /// them is not held back, and a ticket's turn is live for the due only in `Turn` or `Granted` at its own coordinator epoch.
    #[test]
    fn hold_erases_take_the_hold_party_in_fifo_order() {
        let placement = placement();
        let now = Instant::now();
        let mut drains = Drains::default();
        let first = turned(drains.ask_erase(hold_ask(1, 50), &placement, now));
        assert!(drains.erase_ticket_live((COORDINATOR, 1), (HOME_EPOCH.0, first.ticket.seq)));
        assert!(!drains.erase_ticket_live((COORDINATOR, 2), (HOME_EPOCH.0, first.ticket.seq)), "another coordinator epoch");
        let EraseTurnAnswer::Parked(second) = drains.ask_erase(hold_ask(2, 60), &placement, now) else { panic!("HOLD(lineage) is taken"); };
        let EraseTurnAnswer::Parked(third) = drains.ask_erase(hold_ask(3, 70), &placement, now) else { panic!("HOLD(lineage) is taken"); };
        assert!(!drains.erase_ticket_live((COORDINATOR, 1), (HOME_EPOCH.0, second.seq)), "a parked ticket holds no live turn");
        let plain = turned(drains.ask_erase(AskEraseTurn { run: ErasePlan { coordinator: COORDINATOR, plan: [9; 32] },
            units: vec![UnitAnchorKey::from_parts(80, UnitDigest([9; 32]))], ..ask() }, &placement, now));
        assert_ne!(plain.ticket, first.ticket, "an erase without a hold is not held back by HOLD(lineage)");
        drains.grant_erase(hold_ask(1, 50).run, Version(8));
        drains.observe_erase_ends(|_| Some(XactEnd::Commit));
        drains.refresh(&placement, now);
        assert!(matches!(drains.poll_erase(AwaitEraseTurn { run: hold_ask(2, 60).run, coordinator_epoch: 1, ticket: second, k_seen: None },
            &placement, now), EraseTurnAnswer::Turn(_)), "the eldest waiting hold goes next");
        assert_eq!(drains.poll_erase(AwaitEraseTurn { run: hold_ask(3, 70).run, coordinator_epoch: 1, ticket: third, k_seen: None },
            &placement, now), EraseTurnAnswer::Parked(third));
    }

    fn awaiting(turn: EraseTurn) -> AwaitEraseTurn {
        AwaitEraseTurn { run: ask().run, coordinator_epoch: 1, ticket: turn.ticket, k_seen: Some(turn.k) }
    }

    fn turned(answer: EraseTurnAnswer) -> EraseTurn {
        let EraseTurnAnswer::Turn(turn) = answer else { panic!("expected a turn: {answer:?}") };
        turn
    }

    #[test]
    fn turn_budget_survives_park_void_and_refusal() {
        let placement = placement();
        let now = Instant::now();
        let mut drains = Drains::default();
        let first = turned(drains.ask_erase(ask(), &placement, now));
        assert_eq!(drains.ask_erase(ask(), &placement, now), EraseTurnAnswer::Turn(first));
        let residual = drains.request(RECEIVER, vec![PlacedRange::of_cells(150, 200)], &placement);
        assert!(drains.can_drain(residual));
        drains.arms.get_mut(&residual).unwrap().stage = Stage::Draining;
        assert_eq!(drains.check_erase(awaiting(first), &BTreeSet::from([RECEIVER]), None, &placement, now),
            EraseTurnAnswer::Parked(first.ticket));
        drains.arms.remove(&residual);
        let second = turned(drains.poll_erase(awaiting(first), &placement, now));
        assert_eq!(second.ticket, first.ticket);
        assert_eq!(second.k, first.k + 1);

        let behind = drains.request(RECEIVER, vec![PlacedRange::of_cells(1, 100)], &placement);
        drains.grant_erase(ask().run, Version(8));
        assert!(!drains.can_drain(behind));
        drains.observe_erase_ends(|_| Some(XactEnd::Void));
        let third = turned(drains.poll_erase(awaiting(second), &placement, now));
        assert_eq!(third.ticket, first.ticket);
        drains.grant_erase(ask().run, Version(12));
        drains.observe_erase_ends(|_| Some(XactEnd::Refuse));
        let EraseTurnAnswer::Parked(requeued) = drains.poll_erase(awaiting(third), &placement, now) else { panic!("the arm is first"); };
        assert!(requeued.seq > behind);
        assert_eq!(requeued.home_epoch, HOME_EPOCH);
        assert!(drains.can_drain(behind));
    }

    #[test]
    fn turn_reservation_grows_before_later_arm_can_drain() {
        let placement = placement();
        let now = Instant::now();
        let mut drains = Drains::default();
        let first = turned(drains.ask_erase(ask(), &placement, now));

        let movement = drains.request(RECEIVER, vec![PlacedRange::of_cells(1, 100)], &placement);
        let later = drains.request(RECEIVER, vec![PlacedRange::of_cells(150, 200)], &placement);
        assert!(!drains.can_drain(movement));
        assert!(!drains.can_drain(later));
        assert_eq!(drains.poll_erase(awaiting(first), &placement, now), EraseTurnAnswer::Turn(first));
        assert_eq!(drains.poll_erase(awaiting(first), &placement, now + RENEWAL), EraseTurnAnswer::AskAgain);
        assert!(drains.can_drain(movement));
    }

    #[test]
    fn a_parked_ticket_survives_time_but_an_old_turn_cannot_renew_its_replacement() {
        let placement = placement();
        let mut drains = Drains::default();
        let first_arm = drains.request(RECEIVER, vec![PlacedRange::of_cells(1, 100)], &placement);
        let now = Instant::now();
        let EraseTurnAnswer::Parked(ticket) = drains.ask_erase(ask(), &placement, now) else { panic!("the arm is first"); };
        let request = AwaitEraseTurn { run: ask().run, coordinator_epoch: 1, ticket, k_seen: None };
        let later = now + TURN_CAP + RENEWAL;
        assert_eq!(drains.poll_erase(request, &placement, later), EraseTurnAnswer::Parked(ticket));
        drains.arms.remove(&first_arm);
        let turn = turned(drains.poll_erase(request, &placement, later));
        let wrong = AwaitEraseTurn { k_seen: Some(turn.k + 1), ..request };
        assert_eq!(drains.poll_erase(wrong, &placement, later + RENEWAL / 2), EraseTurnAnswer::Turn(turn));
        assert_eq!(drains.poll_erase(request, &placement, later + RENEWAL), EraseTurnAnswer::AskAgain);
    }
    #[test]
    fn cancellation_of_a_requeued_ticket_cannot_withdraw_a_later_run() {
        let placement = placement();
        let now = Instant::now();
        let mut drains = Drains::default();
        let first = turned(drains.ask_erase(ask(), &placement, now));
        let arm = drains.request(RECEIVER, vec![PlacedRange::of_cells(1, 100)], &placement);
        for version in [8, 12, 16] {
            drains.grant_erase(ask().run, Version(version));
            drains.observe_erase_ends(|_| Some(XactEnd::Void));
            drains.refresh(&placement, now);
        }
        let EraseTurnAnswer::Parked(requeued) = drains.poll_erase(awaiting(first), &placement, now) else { panic!("ticket moved behind the arm"); };
        assert!(requeued.seq > arm);
        drains.withdraw_erase(awaiting(first));
        assert_eq!(drains.poll_erase(awaiting(first), &placement, now), EraseTurnAnswer::AskAgain);
        drains.arms.remove(&arm);
        let later = turned(drains.ask_erase(ask(), &placement, now));
        drains.withdraw_erase(awaiting(first));
        assert_eq!(drains.poll_erase(awaiting(later), &placement, now), EraseTurnAnswer::Turn(later));
    }

}
