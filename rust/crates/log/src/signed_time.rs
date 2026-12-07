use std::sync::Arc;

use logkeeper_contract::{Lsn, TimeWitness};
use rtdb_effects::{Monotonic, Tick};

/// The interval the keepers witnessed at one database's newest append: the least and greatest of its acking quorum's
/// clocks. It answers no challenge: a fresh judgement asks a [`crate::KeeperTime`].
///
/// A "before T" write is decided by the `hi` of its own append. Every append's witness is folded, named by the last position it
/// committed, into the header of the writer's next committed entry, so replay finds the very witness a write was
/// decided on, whatever else was appended in between.
pub struct WitnessedTime {
    monotonic: Arc<dyn Monotonic>,
    state: std::sync::Mutex<State>,
}

/// One append's witness, named by the last position the append committed: a write's own witness is the first folded
/// one whose `through` reaches it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FoldedWitness {
    pub through: Lsn,
    pub witness: TimeWitness,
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
    /// The lowest position an entry carrying it was sealed at.
    carried_at: Option<Lsn>,
    since: Tick,
}

impl WitnessedTime {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { monotonic, state: std::sync::Mutex::default() }
    }

    /// Takes `witness` from the append its quorum acknowledged through `through`. The lower bound never falls: a keeper
    /// whose clock lags a later quorum's cannot take back an instant an earlier quorum already witnessed.
    pub fn witnessed(&self, through: Lsn, witness: TimeWitness) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let lo = state.latest.as_ref().map_or(witness.lo, |latest| latest.lo.max(witness.lo));
        state.latest = Some(TimeWitness { lo, ..witness.clone() });
        state.unfolded.push(Unfolded { folded: FoldedWitness { through, witness }, carried_at: None, since: self.monotonic.now() });
    }

    /// Whether a witness has waited at least `beta` unfolded, so the writer appends a `Beacon` to fold it.
    pub fn beacon_due(&self, beta: std::time::Duration) -> bool {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.first().is_some_and(|unfolded| self.monotonic.now().saturating_duration_since(unfolded.since) >= beta)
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
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter_mut().map(|unfolded| {
            unfolded.carried_at = Some(unfolded.carried_at.map_or(at, |carried| carried.min(at)));
            unfolded.folded.clone()
        }).collect()
    }

    /// The newest lower bound among the witnesses no committed entry carries yet, without taking any: what the next
    /// entry sealed carries.
    pub fn pending_lower(&self) -> Option<i64> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter().map(|unfolded| unfolded.folded.witness.lo).max()
    }

    pub fn latest(&self) -> Option<TimeWitness> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).latest.clone()
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::KeeperId;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use super::*;

    fn witness(lo: i64, hi: i64) -> TimeWitness {
        TimeWitness { lo, hi, acks: vec![(KeeperId(1), lo), (KeeperId(2), hi)] }
    }

    #[test]
    fn a_witness_whose_entry_was_withdrawn_folds_into_the_next_and_the_lower_bound_never_falls() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let time = WitnessedTime::new(Arc::clone(det.effects().monotonic()));
        let first = FoldedWitness { through: Lsn(4), witness: witness(1_000, 1_200) };
        time.witnessed(Lsn(4), witness(1_000, 1_200));
        assert_eq!(time.unfolded(Lsn(5)), vec![first.clone()]);

        // The entry at 5 was withdrawn: the one sealed in its place still carries the witness.
        assert_eq!(time.unfolded(Lsn(5)), vec![first]);
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(time.unfolded(Lsn(6)), Vec::new(), "a committed entry folded it");

        time.witnessed(Lsn(5), witness(900, 1_300));
        assert_eq!(time.latest().map(|latest| (latest.lo, latest.hi)), Some((1_000, 1_300)));
    }

    #[test]
    fn witnesses_of_appends_that_committed_back_to_back_all_fold_each_naming_its_own_position() {
        let det = DeterministicEffects::new(Seed(2), FaultPlan::empty()).unwrap();
        let time = WitnessedTime::new(Arc::clone(det.effects().monotonic()));
        time.witnessed(Lsn(4), witness(1_000, 1_200));
        time.witnessed(Lsn(6), witness(1_500, 1_900));
        let folded = time.unfolded(Lsn(7));
        assert_eq!(folded.iter().map(|folded| (folded.through, folded.witness.hi)).collect::<Vec<_>>(),
            vec![(Lsn(4), 1_200), (Lsn(6), 1_900)]);
        assert!(time.beacon_due(std::time::Duration::ZERO));
        time.committed(Lsn(7), Lsn(7));
        assert!(!time.beacon_due(std::time::Duration::ZERO));
    }

    #[test]
    fn a_beacon_becomes_due_after_the_injected_runtime_interval() {
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let time = WitnessedTime::new(Arc::clone(&monotonic));
            let beta = std::time::Duration::from_secs(5);
            time.witnessed(Lsn(4), witness(1_000, 1_200));
            assert!(!time.beacon_due(beta));
            monotonic.sleep(beta).await;
            assert!(time.beacon_due(beta));
        });
    }
}
