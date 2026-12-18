use logkeeper_contract::{
    ClockBounds, DurableTimeFact, Lsn, SafeLowerBound, Stamps, TimeWitness, quorum_offline_lower,
};
use rtdb_value::lapse::WitnessedLower;

/// The writer's latest keeper witness state, keeping live online append
/// observations strictly distinct from offline durable facts restored by
/// replay after restart (`WitnessedTime::resume`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LatestWitness {
    /// Observed from a verified append in the current writer process.
    /// `fact` is already widened ONCE under the seat's X-7 `ClockBounds`;
    /// `raw` retains the raw keeper `TimeWitness` solely for local clock-offset
    /// tracking (`observe_append_witness`) and is never judged against deadlines.
    Online {
        fact: DurableTimeFact,
        raw: TimeWitness,
    },
    /// Restored from durable log replay after restart (`WitnessedTime::resume`).
    /// Offline evidence only: never treated as a fresh online observation.
    Replayed(DurableTimeFact),
}

impl LatestWitness {
    pub const fn durable_fact(self) -> DurableTimeFact {
        match self {
            Self::Online { fact, .. } | Self::Replayed(fact) => fact,
        }
    }

    /// Already-widened true-time lower bound (`<= t_end`). Never re-subtract `max_ahead_us`.
    pub const fn safe_lower(self) -> SafeLowerBound {
        self.durable_fact().lower_bound()
    }

    pub const fn witnessed_lower(self) -> WitnessedLower {
        WitnessedLower::from_durable_fact(self.durable_fact())
    }

    /// Raw keeper readings only when observed online by this process (`None` for replayed evidence).
    pub const fn online_raw(self) -> Option<TimeWitness> {
        match self {
            Self::Online { raw, .. } => Some(raw),
            Self::Replayed(_) => None,
        }
    }

    pub const fn is_online(self) -> bool {
        matches!(self, Self::Online { .. })
    }
}

/// The widened-once keeper time fact for one database's newest append.
/// It answers no challenge: a fresh judgement asks a [`crate::KeeperTime`].
#[derive(Default)]
pub struct WitnessedTime {
    state: std::sync::Mutex<State>,
}

/// The writer's folded Tier 3 durable time fact for one keeper round, named by
/// log position. Already widened ONCE under the X-7 `ClockBounds` in force when
/// recorded, so replay is deterministic even if `ClockBounds` later changes.
///
/// Append witnesses name the last position the append committed.
/// A Beacon's fresh keeper round names the Beacon that sealed and folded it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FoldedWitness {
    pub through: Lsn,
    pub(crate) fact: DurableTimeFact,
}

impl FoldedWitness {
    pub const fn durable_fact(&self) -> DurableTimeFact {
        self.fact
    }

    /// Already-widened true-time lower bound (`<= t_end`).
    pub const fn safe_lower(&self) -> SafeLowerBound {
        self.fact.lower_bound()
    }

    pub const fn witnessed_lower(&self) -> WitnessedLower {
        WitnessedLower::from_durable_fact(self.fact)
    }

    /// Wire pair `(safe_lower_us, safe_upper_us)` persisted in `RTE\x03`.
    pub const fn wire_bounds(&self) -> (i64, i64) {
        let lo = self.fact.safe_lower_us();
        let hi = match self.fact.safe_upper_us() {
            Some(hi) => hi,
            None => lo,
        };
        (lo, hi)
    }

    /// Widens raw pre-sync or fresh keeper `stamps` ONCE using each stamp's
    /// authenticated signed `clock_bounds` joined with the `bounds` floor into
    /// a Tier 3 [`FoldedWitness`].
    pub(crate) fn from_stamps_with_bounds(
        through: Lsn,
        stamps: &Stamps,
        faulty: usize,
        bounds: ClockBounds,
    ) -> Self {
        let floor = if bounds.is_valid() { bounds } else { ClockBounds::DEFAULT };
        let per_answer: Vec<(i64, ClockBounds)> = stamps
            .stamps
            .iter()
            .map(|stamp| {
                let b = stamp.clock_bounds.union(floor).unwrap_or(floor);
                (stamp.at_us, b)
            })
            .collect();
        let (safe_lo, effective) = logkeeper_contract::quorum_offline_lower_per_answer(&per_answer, faulty)
            .map(|bound| (bound.as_micros(), bound.clock_bounds()))
            .unwrap_or_else(|_| {
                let effective = stamps
                    .clock_bounds()
                    .and_then(|b| b.union(floor))
                    .unwrap_or(floor);
                let raw = TimeWitness::of(stamps.stamps.iter().map(|s| s.at_us));
                let max_ahead = i64::try_from(effective.max_ahead_us).unwrap_or(i64::MAX);
                (raw.lo.saturating_sub(max_ahead), effective)
            });
        let safe_hi = per_answer
            .iter()
            .map(|&(at_us, b)| {
                let max_behind = i64::try_from(b.max_behind_us).unwrap_or(i64::MAX);
                at_us.saturating_add(max_behind)
            })
            .max()
            .unwrap_or(safe_lo)
            .max(safe_lo);
        let fact = DurableTimeFact::from_persisted(safe_lo, Some(safe_hi), effective)
            .expect("validated bounds with safe_lo <= safe_hi");
        Self { through, fact }
    }

    /// Restores a previously widened `RTE\x03` persisted entry without re-widening.
    pub(crate) fn from_persisted(through: Lsn, safe_lower_us: i64, safe_upper_us: i64) -> Option<Self> {
        let fact = DurableTimeFact::from_persisted(safe_lower_us, Some(safe_upper_us), ClockBounds::DEFAULT)?;
        Some(Self { through, fact })
    }

    /// Constructs a folded witness from an authenticated idle Beacon's already-widened lower bound.
    pub(crate) fn from_idle_lower(through: Lsn, safe_lower: SafeLowerBound) -> Self {
        Self { through, fact: DurableTimeFact::from_safe_lower(safe_lower) }
    }
}

#[derive(Default)]
struct State {
    latest: Option<LatestWitness>,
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

    /// Records `stamps` from the append its quorum acknowledged through `through`,
    /// widening ONCE under `bounds` into a [`FoldedWitness`] / [`DurableTimeFact`].
    ///
    /// The lower bound never falls: a keeper whose clock lags a later quorum's
    /// cannot take back an instant an earlier quorum already witnessed.
    pub fn witnessed(&self, through: Lsn, stamps: Stamps, faulty: usize, bounds: ClockBounds) {
        let raw_now = TimeWitness::of(stamps.stamps.iter().map(|stamp| stamp.at_us));
        let folded = FoldedWitness::from_stamps_with_bounds(through, &stamps, faulty, bounds);
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let merged_fact = match state.latest {
            Some(prev) => prev.durable_fact().max_floor(folded.durable_fact()),
            None => folded.durable_fact(),
        };
        let merged_raw = match state.latest.and_then(LatestWitness::online_raw) {
            Some(prev) => {
                let lo = prev.lo.max(raw_now.lo);
                TimeWitness { lo, hi: raw_now.hi.max(lo) }
            }
            None => raw_now,
        };
        state.latest = Some(LatestWitness::Online { fact: merged_fact, raw: merged_raw });
        state.unfolded.push(Unfolded { folded, stamps, carried_at: None });
    }

    /// The entries at `from..=through` committed: the witnesses one of them carried are folded.
    pub fn committed(&self, from: Lsn, through: Lsn) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.retain(|unfolded| !unfolded.carried_at.is_some_and(|at| from <= at && at <= through));
    }

    /// Resumes from the newest already-widened durable fact replay found folded
    /// in the log, which no append of this writer has witnessed yet. Stored as
    /// [`LatestWitness::Replayed`] (offline evidence, never online).
    pub fn resume(&self, witness: Option<DurableTimeFact>) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.latest.is_none() {
            state.latest = witness.map(LatestWitness::Replayed);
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

    /// The newest already-widened true-time lower bound among witnesses no
    /// committed entry carries yet, without taking any. Callers MUST NOT
    /// subtract `max_ahead_us` again.
    pub fn pending_lower(&self) -> Option<SafeLowerBound> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .unfolded
            .iter()
            .map(|unfolded| unfolded.folded.safe_lower())
            .reduce(SafeLowerBound::max_floor)
    }

    /// Returns the latest witness, explicitly tagged as [`LatestWitness::Online`]
    /// or [`LatestWitness::Replayed`].
    pub fn latest(&self) -> Option<LatestWitness> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).latest
    }

    /// Returns the newest already-widened true-time lower bound (whether online
    /// or resumed from replay). Never re-subtract `max_ahead_us`.
    pub fn latest_safe_lower(&self) -> Option<SafeLowerBound> {
        self.latest().map(LatestWitness::safe_lower)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_witness_whose_entry_was_withdrawn_folds_into_the_next_and_the_lower_bound_never_falls() {
        let time = WitnessedTime::new();
        let bounds = ClockBounds::DEFAULT; // behind = 500ms, ahead = 1.5s
        let first = FoldedWitness::from_stamps_with_bounds(
            Lsn(4),
            &test_stamps(Lsn(4), 10_000_000, 10_200_000),
            1,
            bounds,
        );
        assert_eq!(first.safe_lower().as_micros(), 8_500_000);
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 10_000_000, 10_200_000), 1, bounds);
        assert_eq!(time.pending_lower().map(SafeLowerBound::as_micros), Some(8_500_000));
        assert_eq!(time.unfolded(Lsn(5)), vec![first.clone()]);

        // The entry at 5 was withdrawn: the one sealed in its place still carries the witness.
        assert_eq!(time.unfolded(Lsn(5)), vec![first]);
        time.committed(Lsn(5), Lsn(5));
        assert_eq!(time.unfolded(Lsn(6)), Vec::new(), "a committed entry folded it");
        assert_eq!(time.pending_lower(), None);

        time.witnessed(Lsn(5), test_stamps(Lsn(5), 9_000_000, 10_300_000), 1, bounds);
        let latest = time.latest().unwrap();
        assert!(latest.is_online());
        assert_eq!(latest.safe_lower().as_micros(), 8_500_000);
        assert_eq!(latest.durable_fact().safe_upper_us(), Some(10_800_000));
    }

    #[test]
    fn a_lagging_quorum_never_inverts_the_latest_interval() {
        let time = WitnessedTime::new();
        let bounds = ClockBounds::EXACT;
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 2_000, 2_200), 1, bounds);
        time.witnessed(Lsn(5), test_stamps(Lsn(5), 900, 1_300), 1, bounds);
        let fact = time.latest().unwrap().durable_fact();
        assert_eq!((fact.safe_lower_us(), fact.safe_upper_us()), (2_000, Some(2_000)));
    }

    #[test]
    fn witnesses_of_appends_that_committed_back_to_back_all_fold_each_naming_its_own_position() {
        let time = WitnessedTime::new();
        let bounds = ClockBounds::EXACT;
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 1_000, 1_200), 1, bounds);
        time.witnessed(Lsn(6), test_stamps(Lsn(6), 1_500, 1_900), 1, bounds);
        let folded = time.unfolded(Lsn(7));
        assert_eq!(
            folded.iter().map(|folded| (folded.through, folded.wire_bounds().1)).collect::<Vec<_>>(),
            vec![(Lsn(4), 1_200), (Lsn(6), 1_900)],
        );
        time.committed(Lsn(7), Lsn(7));
        assert_eq!(time.unfolded(Lsn(8)), Vec::new());
    }

    #[test]
    fn resume_marks_replayed_evidence_offline_and_preserves_floor_across_live_appends() {
        let time = WitnessedTime::new();
        let wide = ClockBounds::new(500_000, 10_000_000, 500).unwrap();
        let persisted = DurableTimeFact::from_persisted(50_000_000, Some(60_000_000), wide).unwrap();
        time.resume(Some(persisted));

        let resumed = time.latest().expect("resumed fact present");
        assert!(!resumed.is_online(), "replayed evidence must not pose as an online append");
        assert_eq!(resumed.online_raw(), None);
        assert_eq!(resumed.safe_lower().as_micros(), 50_000_000);
        assert_eq!(resumed.durable_fact().widened_under(), wide);

        // A live append below the resumed floor transitions to Online without dropping the floor.
        time.witnessed(Lsn(9), test_stamps(Lsn(9), 40_000_000, 41_000_000), 1, ClockBounds::DEFAULT);
        let live = time.latest().expect("live append present");
        assert!(live.is_online());
        assert!(live.online_raw().is_some());
        assert_eq!(live.safe_lower().as_micros(), 50_000_000);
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
            through, [7; 32], time, ClockBounds::DEFAULT, [0; 32]).unwrap()
    }).collect();
    Stamps { segment, nonce: None, stamps }
}
