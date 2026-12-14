use logkeeper_contract::{Lsn, Stamps, TimeWitness};

/// The interval the keepers witnessed at one database's newest append: the least and greatest of its acking quorum's
/// clocks. It answers no challenge: a fresh judgement asks a [`crate::KeeperTime`].
#[derive(Default)]
pub struct WitnessedTime {
    state: std::sync::Mutex<State>,
}

/// The writer's folded interval for one keeper round, named by log position.
/// Append witnesses name the last position the append committed.
/// A Beacon's fresh keeper round names the Beacon that sealed and folded it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FoldedWitness {
    pub through: Lsn,
    pub(crate) bounds: TimeWitness,
}

impl FoldedWitness {
    pub fn interval(&self) -> TimeWitness {
        self.bounds
    }

    pub(crate) fn from_stamps(through: Lsn, stamps: &Stamps) -> Self {
        Self { through, bounds: TimeWitness::of(stamps.stamps.iter().map(|stamp| stamp.at_us)) }
    }
}

#[derive(Default)]
struct State {
    latest: Option<TimeWitness>,
    /// Witnesses no committed entry carries yet, oldest first: every entry sealed until one does folds them all, so an
    /// entry withdrawn after sealing loses none.
    unfolded: Vec<Unfolded>,
}

struct Unfolded {
    folded: FoldedWitness,
    /// The idle Beacon can still attest to this round before an entry folds it.
    stamps: Stamps,
    /// The lowest position an entry carrying it was sealed at.
    carried_at: Option<Lsn>,
}

impl WitnessedTime {
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes `witness` from the append its quorum acknowledged through `through`. The lower bound never falls: a keeper
    /// whose clock lags a later quorum's cannot take back an instant an earlier quorum already witnessed. The upper
    /// bound never falls below the lower, so a lagging quorum whose whole interval precedes the earlier lower bound
    /// narrows the latest interval to that instant instead of inverting it.
    pub fn witnessed(&self, through: Lsn, stamps: Stamps) {
        let folded = FoldedWitness::from_stamps(through, &stamps);
        let witness = folded.interval();
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let lo = state.latest.as_ref().map_or(witness.lo, |latest| latest.lo.max(witness.lo));
        state.latest = Some(TimeWitness { lo, hi: witness.hi.max(lo) });
        state.unfolded.push(Unfolded { folded, stamps, carried_at: None });
    }

    /// The entries at `from..=through` committed: the witnesses one of them carried are folded.
    pub fn committed(&self, from: Lsn, through: Lsn) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.retain(|unfolded| !unfolded.carried_at.is_some_and(|at| from <= at && at <= through));
    }

    /// Resumes from the newest interval replay found folded in the log, which no append of this writer has witnessed yet.
    pub fn resume(&self, witness: Option<TimeWitness>) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.latest.is_none() {
            state.latest = witness;
        }
    }

    /// The witnesses an entry sealed at `at` folds: every one no committed entry carries yet.
    pub fn unfolded(&self, at: Lsn) -> Vec<FoldedWitness> {
        self.carry_unfolded(at, |unfolded| unfolded.folded.clone())
    }

    pub(crate) fn unfolded_rounds(&self, at: Lsn) -> Vec<rtdb_history::frame_header::IdleRound> {
        self.carry_unfolded(at, |unfolded| rtdb_history::frame_header::IdleRound {
            through: unfolded.folded.through, stamps: unfolded.stamps.clone(),
        })
    }

    fn carry_unfolded<T>(&self, at: Lsn, carry: impl Fn(&Unfolded) -> T) -> Vec<T> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter_mut().map(|unfolded| {
            unfolded.carried_at = Some(unfolded.carried_at.map_or(at, |carried| carried.min(at)));
            carry(unfolded)
        }).collect()
    }

    /// The newest lower bound among the witnesses no committed entry carries yet, without taking any: what the next
    /// entry sealed carries.
    pub fn pending_lower(&self) -> Option<i64> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter().map(|unfolded| unfolded.folded.interval().lo).max()
    }

    pub fn latest(&self) -> Option<TimeWitness> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).latest.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_witness_whose_entry_was_withdrawn_folds_into_the_next_and_the_lower_bound_never_falls() {
        let time = WitnessedTime::new();
        let first = FoldedWitness::from_stamps(Lsn(4), &test_stamps(Lsn(4), 1_000, 1_200));
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 1_000, 1_200));
        assert_eq!(time.unfolded(Lsn(5)), vec![first.clone()]);

        // The entry at 5 was withdrawn: the one sealed in its place still carries the witness.
        assert_eq!(time.unfolded(Lsn(5)), vec![first]);
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(time.unfolded(Lsn(6)), Vec::new(), "a committed entry folded it");

        time.witnessed(Lsn(5), test_stamps(Lsn(5), 900, 1_300));
        assert_eq!(time.latest().map(|latest| (latest.lo, latest.hi)), Some((1_000, 1_300)));
    }

    #[test]
    fn a_lagging_quorum_never_inverts_the_latest_interval() {
        let time = WitnessedTime::new();
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 2_000, 2_200));
        time.witnessed(Lsn(5), test_stamps(Lsn(5), 900, 1_300));
        assert_eq!(time.latest().map(|latest| (latest.lo, latest.hi)), Some((2_000, 2_000)));
    }

    #[test]
    fn witnesses_of_appends_that_committed_back_to_back_all_fold_each_naming_its_own_position() {
        let time = WitnessedTime::new();
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 1_000, 1_200));
        time.witnessed(Lsn(6), test_stamps(Lsn(6), 1_500, 1_900));
        let folded = time.unfolded(Lsn(7));
        assert_eq!(folded.iter().map(|folded| (folded.through, folded.interval().hi)).collect::<Vec<_>>(),
            vec![(Lsn(4), 1_200), (Lsn(6), 1_900)]);
        time.committed(Lsn(7), Lsn(7));
        assert_eq!(time.unfolded(Lsn(8)), Vec::new());
    }
}

#[cfg(test)]
pub(crate) fn test_stamps(through: Lsn, lo: i64, hi: i64) -> Stamps {
    use logkeeper_contract::{KeeperId, PositionState, SegmentId, SignedPosition, Zone};
    let segment = SegmentId(1);
    let identities = logkeeper_testkit::TestIdentities::new();
    let stamps = [lo, hi].into_iter().enumerate().map(|(i, time)| {
        let keeper = KeeperId(i as u128 + 1);
        let zone = Zone::new(format!("az{i}")).unwrap();
        SignedPosition::sign(&identities.issue(keeper, zone), segment, PositionState::Open,
            through, [7; 32], time, [0; 32]).unwrap()
    }).collect();
    Stamps { segment, nonce: None, stamps }
}
