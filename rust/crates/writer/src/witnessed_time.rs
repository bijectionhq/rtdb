//! The latest bound on trusted time that a writer holds, and whether its log records it yet.
//!
//! The log answers an append without a time, so each bound comes from a reading that the writer asked for. A bound that the
//! log does not record yet goes into the next entry, so the writer that comes after this one decides under no earlier time.

use std::sync::{Mutex, PoisonError, atomic::{AtomicU64, Ordering}};

use rtdb_domain::{lapse::{DurableTimeFact, SafeLowerBound, WitnessedLower}, time::TimeWindow};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_tx::record_codec::FoldedWitness;

#[path = "witnessed_time_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witnessed_time_step;
use witnessed_time_step as step;

#[derive(Default)]
pub struct WitnessedTime {
    state: Mutex<State>,
    /// Positions excluded by this word can neither take nor put back a reading.
    fold_hint: AtomicU64,
}

#[derive(Default)]
struct State {
    latest: Option<SafeLowerBound>,
    /// The newest reading that no committed entry carries. It is at or above each earlier one, so it stands for them all.
    pending: Option<Pending>,
}

struct Pending {
    folded: FoldedWitness,
    /// The position of the entry in flight that carries it. An entry that is withdrawn leaves the reading here. A later entry
    /// commits only behind that one, so it needs no copy.
    carried_at: Option<Lsn>,
}

/// One frame can take at most the newest pending reading.
/// Keep it inline until the frame captures its own witness list.
pub(crate) struct UnfoldedWitness(Option<FoldedWitness>);

impl std::ops::Deref for UnfoldedWitness {
    type Target = [FoldedWitness];
    fn deref(&self) -> &Self::Target { self.0.as_slice() }
}

impl State {
    fn raise(&mut self, bound: Option<SafeLowerBound>) {
        self.latest = match (self.latest, bound) {
            (Some(held), Some(bound)) => Some(held.max_floor(bound)),
            (held, bound) => held.or(bound),
        };
    }

    /// Raises the floor to what a replay knows: the newest fact among the entries that it read, and the bound that its head
    /// folded. A replay from a later root reads fewer entries, so either one can be the later.
    fn resume(&mut self, replayed: Option<DurableTimeFact>, head: Option<WitnessedLower>) {
        self.raise(replayed.and_then(|fact| SafeLowerBound::from_widened(fact.safe_lower_us(), fact.widened_under())));
        self.raise(head.and_then(|bound| SafeLowerBound::from_widened(bound.as_micros(), rtdb_domain::lapse::ClockBounds::DEFAULT)));
    }
}

impl WitnessedTime {
    fn state(&self) -> impl std::ops::Deref<Target = State> + '_ {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Publish every transition before releasing the same lock that orders the readings.
    /// A miss takes effect at the load, while a hit always rechecks the exact state under the lock.
    fn update<T>(&self, edit: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let result = edit(&mut state);
        let pending = state.pending.as_ref().map(|pending| pending.carried_at.map(|lsn| lsn.0));
        self.fold_hint.store(step::fold_hint(pending), Ordering::Release);
        result
    }

    fn may_carry(&self, at: Lsn) -> bool {
        step::may_carry(self.fold_hint.load(Ordering::Acquire), at.0)
    }

    /// Takes a reading that was asked for after `through` was acknowledged. The bound never falls: a later reading can only
    /// know less.
    pub(crate) fn observe(&self, through: Lsn, window: TimeWindow) {
        let Some(folded) = FoldedWitness::sampled(through, window) else { return };
        self.update(|state| {
            if !step::advances(state.latest.map(SafeLowerBound::as_micros), folded.safe_lower().as_micros()) { return; }
            state.raise(Some(folded.safe_lower()));
            state.pending = Some(Pending { folded, carried_at: None });
        });
    }

    /// The reading that an entry sealed at `at` folds. An entry that is sealed again folds the same one.
    pub(crate) fn unfolded(&self, at: Lsn) -> UnfoldedWitness {
        if !self.may_carry(at) { return UnfoldedWitness(None); }
        self.update(|state| {
            let Some(pending) = state.pending.as_mut().filter(|pending| step::can_fold(pending.carried_at.map(|lsn| lsn.0), at.0))
                else { return UnfoldedWitness(None) };
            pending.carried_at = Some(at);
            UnfoldedWitness(Some(pending.folded.clone()))
        })
    }

    /// The entries at `from..=through` committed.
    pub(crate) fn committed(&self, from: Lsn, through: Lsn) {
        let candidate = self.fold_hint.load(Ordering::Acquire);
        if !step::committed(Some(candidate), from.0, through.0) { return; }
        self.update(|state| {
            let carrier = state.pending.as_ref().and_then(|pending| pending.carried_at);
            if step::committed(carrier.map(|lsn| lsn.0), from.0, through.0) {
                state.pending = None;
            }
        });
    }

    /// The entry at `at` was sealed again without a reading.
    pub(crate) fn uncarry(&self, at: Lsn) {
        if !self.may_carry(at) { return; }
        self.update(|state| {
            if let Some(pending) = &mut state.pending {
                pending.carried_at = step::after_reseal(pending.carried_at.map(|lsn| lsn.0), at.0).map(Lsn);
            }
        });
    }

    /// The entries above `head` were withdrawn. Their reading goes into a later one.
    pub(crate) fn discard_carried_above(&self, head: Lsn) {
        self.update(|state| {
            if let Some(pending) = &mut state.pending {
                pending.carried_at = step::after_withdrawal(pending.carried_at.map(|lsn| lsn.0), head.0).map(Lsn);
            }
        });
    }

    /// Resumes from what a replay of the committed log knows of time. A reading that the log records already is not folded
    /// again.
    pub(crate) fn resume(&self, replayed: Option<DurableTimeFact>, head: Option<WitnessedLower>) {
        self.update(|state| {
            state.resume(replayed, head);
            let recorded = step::recorded_floor(replayed.map(|fact| fact.safe_lower_us()), head.map(WitnessedLower::as_micros));
            state.pending = state.pending.take()
                .filter(|pending| step::still_pending(recorded, pending.folded.safe_lower().as_micros()))
                .map(|pending| Pending { carried_at: None, ..pending });
        });
    }

    /// The bound that the next entry folds.
    pub(crate) fn pending_lower(&self) -> Option<SafeLowerBound> {
        self.state().pending.as_ref().map(|pending| pending.folded.safe_lower())
    }

    pub(crate) fn latest_safe_lower(&self) -> Option<SafeLowerBound> { self.state().latest }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reading(lower: u64) -> TimeWindow { TimeWindow::from_bound(lower, 50).unwrap() }

    fn pending(time: &WitnessedTime) -> Option<i64> { time.pending_lower().map(SafeLowerBound::as_micros) }

    #[test]
    fn only_a_possible_carrier_needs_the_lock_and_both_extremes_remain_exact() {
        let positions = [0, 1, 5, 6, 512, u64::MAX - 1, u64::MAX].map(Lsn);
        for at in positions {
            let time = WitnessedTime::default();
            assert!(!time.may_carry(Lsn(5)));
            assert!(time.unfolded(at).is_empty());
            time.observe(Lsn(0), reading(1_000));
            assert!(positions.iter().all(|pos| time.may_carry(*pos)));
            assert_eq!(time.unfolded(at).len(), 1);
            for other in positions {
                if other == at { continue; }
                if at.0 != u64::MAX { assert!(!time.may_carry(other)); }
                time.committed(other, other);
                assert!(time.unfolded(other).is_empty());
                time.uncarry(other);
                assert!(time.unfolded(other).is_empty());
                assert_eq!(time.unfolded(at).len(), 1);
            }
            time.uncarry(at);
            assert_eq!(time.unfolded(Lsn(5)).len(), 1);
            time.discard_carried_above(Lsn(4));
            assert_eq!(time.unfolded(Lsn(6)).len(), 1);
            time.resume(None, None);
            assert_eq!(time.unfolded(at).len(), 1);
            time.committed(Lsn(at.0.saturating_sub(1)), Lsn(at.0.saturating_add(1)));
            assert!(!time.may_carry(Lsn(5)));
            assert!(time.unfolded(at).is_empty());
        }
    }

    #[test]
    fn replacing_an_in_flight_witness_exposes_the_new_reading_to_the_next_frame() {
        let time = WitnessedTime::default();
        time.observe(Lsn(4), reading(1_000));
        assert_eq!(time.unfolded(Lsn(5)).len(), 1);
        time.observe(Lsn(4), reading(900));
        assert!(!time.may_carry(Lsn(6)));
        time.observe(Lsn(4), reading(2_000));
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(time.unfolded(Lsn(6))[0].safe_lower().as_micros(), 2_000);
        time.resume(DurableTimeFact::from_persisted(2_000, None, rtdb_domain::lapse::ClockBounds::DEFAULT), None);
        assert!(!time.may_carry(Lsn(6)));
        assert!(time.unfolded(Lsn(6)).is_empty());
    }

    #[test]
    fn the_inline_reading_belongs_to_the_capture_that_took_it() {
        let time = WitnessedTime::default();
        let earlier = FoldedWitness::sampled(Lsn(4), reading(1_000)).unwrap();
        time.observe(Lsn(4), reading(1_000));
        let selected = time.unfolded(Lsn(5));
        assert!(std::ptr::eq(selected.as_ptr(), selected.0.as_ref().unwrap()));
        assert!(time.unfolded(Lsn(6)).is_empty());
        time.observe(Lsn(5), reading(2_000));
        let later = time.unfolded(Lsn(6));
        assert_eq!(&*selected, std::slice::from_ref(&earlier));
        assert_eq!(later.to_vec(), vec![FoldedWitness::sampled(Lsn(5), reading(2_000)).unwrap()]);
    }

    #[test]
    fn a_reading_goes_into_one_entry_at_a_time_until_that_one_commits() {
        let time = WitnessedTime::default();
        time.observe(Lsn(4), reading(1_000));
        assert_eq!(time.unfolded(Lsn(5)).len(), 1);
        assert_eq!(time.unfolded(Lsn(5)).len(), 1, "a frame that is sealed again carries it again");
        assert!(time.unfolded(Lsn(6)).is_empty(), "the entry before it carries the reading");
        time.discard_carried_above(Lsn(4));
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(pending(&time), Some(1_000), "the entry that carried it was withdrawn");

        assert_eq!(time.unfolded(Lsn(5)).len(), 1);
        time.committed(Lsn(5), Lsn(7));
        assert_eq!(pending(&time), None);
        assert!(time.unfolded(Lsn(8)).is_empty());
        assert_eq!(time.latest_safe_lower().map(SafeLowerBound::as_micros), Some(1_000));
    }

    #[test]
    fn an_earlier_reading_neither_lowers_the_bound_nor_replaces_the_pending_one() {
        let time = WitnessedTime::default();
        time.observe(Lsn(4), reading(2_000));
        time.observe(Lsn(5), reading(900));
        assert_eq!(pending(&time), Some(2_000));
        assert_eq!(time.latest_safe_lower().map(SafeLowerBound::as_micros), Some(2_000));
    }

    #[test]
    fn a_newer_reading_is_not_folded_by_the_entry_that_carried_the_older_one() {
        let time = WitnessedTime::default();
        time.observe(Lsn(4), reading(1_000));
        assert_eq!(time.unfolded(Lsn(5)).len(), 1);
        time.observe(Lsn(4), reading(2_000));
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(pending(&time), Some(2_000));
    }

    #[test]
    fn a_replay_that_read_the_reading_back_settles_it_and_an_older_replay_does_not() {
        let time = WitnessedTime::default();
        time.observe(Lsn(4), reading(2_000));
        let fact = |lower| DurableTimeFact::from_persisted(lower, None, rtdb_domain::lapse::ClockBounds::DEFAULT);
        time.resume(fact(1_500), None);
        assert_eq!(pending(&time), Some(2_000));
        time.resume(fact(2_000), None);
        assert_eq!(pending(&time), None);
        time.resume(None, None);
        assert_eq!(time.latest_safe_lower().map(SafeLowerBound::as_micros), Some(2_000));
    }
}
