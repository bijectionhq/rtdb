use logkeeper_contract::{
    BatchSeal, ClockBounds, DurableTimeFact, Lsn, SafeLowerBound, Stamps, TimeWitness, VerifiedAppend, VerifiedPacket,
    ZERO_NONCE,
};
use rtdb_domain::lapse::WitnessedLower;

#[allow(clippy::indexing_slicing, reason = "The mark scan proves its index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod signed_time_step;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carried_marks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replayed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod witness_step;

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
    /// Holds the lower bound alone. No reader gets an upper one.
    pub(crate) fact: DurableTimeFact,
    /// The latest instant that a reading of the round allows, which the stored entry names. One fast keeper sets it as far
    /// ahead as it likes, so nothing decides by it and only [`Self::wire_bounds`] tells it. A judgement that needs an upper
    /// end asks for a round, which holds it to a limit ([`crate::DatabaseLog::take_round`]).
    stored_upper_us: Option<i64>,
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

    /// Wire pair `(safe_lower_us, safe_upper_us)` persisted in `RTE\x04` or `RTZ\x04`. `None` where no upper bound is known,
    /// which the entry format cannot say.
    pub const fn wire_bounds(&self) -> Option<(i64, i64)> {
        signed_time_step::wire_bounds(self.fact.safe_lower_us(), self.stored_upper_us)
    }

    /// Widens raw pre-sync or fresh keeper `stamps` ONCE using each stamp's
    /// authenticated signed `clock_bounds` joined with the `bounds` floor into
    /// a Tier 3 [`FoldedWitness`].
    #[allow(clippy::expect_used, reason = "The bounds are a union of valid bounds or the valid floor.")]
    pub(crate) fn from_stamps_with_bounds(
        through: Lsn,
        stamps: &Stamps,
        faulty: usize,
        bounds: ClockBounds,
    ) -> Self {
        let floor = signed_time_step::clock_floor(bounds.is_valid(), bounds, ClockBounds::DEFAULT);
        let per_answer: Vec<(i64, ClockBounds)> = stamps
            .stamps
            .iter()
            .map(|stamp| (stamp.at_us, stamp.clock_bounds))
            .collect();
        let (lower, effective) = logkeeper_contract::quorum_offline_lower_with_floor(&per_answer, faulty, floor)
            .map(|bound| (Some(bound.as_micros()), bound.clock_bounds()))
            .unwrap_or_else(|_| {
                let effective = stamps
                    .clock_bounds()
                    .and_then(|b| b.union(floor))
                    .unwrap_or(floor);
                // A failed widening (e.g. i64 underflow) cannot justify
                // advancing a deadline. Never substitute a raw clock reading.
                (None, effective)
            });
        let safe_lo = signed_time_step::lower_or_min(lower);
        // Offline envelope of samples only. It cannot date the WAL sync. A sample whose signed bounds are not valid bounds
        // nothing. No verified stamp carries such bounds.
        let safe_hi = per_answer
            .iter()
            .fold(safe_lo, |held, &(at_us, signed)| {
                witness_step::raised(held, at_us, signed.union(floor).map_or(u64::MAX, |bounds| bounds.max_behind_us))
            });
        let fact = DurableTimeFact::from_persisted(safe_lo, None, effective).expect("the bounds are valid");
        Self { through, fact, stored_upper_us: Some(safe_hi) }
    }

    /// Restores a previously widened `RTE\x04` or `RTZ\x04` persisted entry without re-widening.
    pub(crate) fn from_persisted(through: Lsn, safe_lower_us: i64, safe_upper_us: i64) -> Option<Self> {
        if !signed_time_step::persisted_interval(safe_lower_us, safe_upper_us) { return None; }
        let fact = DurableTimeFact::from_persisted(safe_lower_us, None, ClockBounds::DEFAULT)?;
        Some(Self { through, fact, stored_upper_us: Some(safe_upper_us) })
    }

    /// Constructs a folded witness from an authenticated idle Beacon's already-widened lower bound.
    pub(crate) fn from_idle_lower(through: Lsn, safe_lower: SafeLowerBound) -> Self {
        Self { through, fact: DurableTimeFact::from_safe_lower(safe_lower), stored_upper_us: None }
    }
}

#[derive(Default)]
struct State {
    latest: Option<LatestWitness>,
    /// Witnesses no committed entry carries yet, oldest first: every entry sealed until one does folds them all, so an
    /// entry withdrawn after sealing loses none.
    unfolded: Vec<Unfolded>,
}

impl State {
    /// Raises the retained floor to `floor`. An online observation stays one, and replayed evidence never becomes one.
    fn raise(&mut self, floor: Option<DurableTimeFact>) {
        let Some(floor) = floor else { return };
        self.latest = Some(match self.latest {
            Some(LatestWitness::Online { fact, raw }) => LatestWitness::Online { fact: fact.max_floor(floor), raw },
            Some(LatestWitness::Replayed(prev)) => LatestWitness::Replayed(prev.max_floor(floor)),
            None => LatestWitness::Replayed(floor),
        });
    }
}

/// The floor of a replay that kept `fact` and whose head folded `head` ([`replayed::floor`]). The head stores no upper bound
/// and no clock policy, so a floor that only the head knows has no upper bound.
fn replayed_floor(fact: Option<DurableTimeFact>, head: Option<WitnessedLower>) -> Option<DurableTimeFact> {
    let lower = replayed::floor(fact.map(DurableTimeFact::safe_lower_us), head.map(WitnessedLower::as_micros))?;
    match fact {
        Some(fact) if signed_time_step::reuse_fact(fact.safe_lower_us(), lower) => Some(fact),
        _ => DurableTimeFact::from_persisted(lower, None, ClockBounds::DEFAULT),
    }
}

struct Unfolded {
    folded: FoldedWitness,
    /// The idle Beacon can still attest to this round before an entry folds it.
    stamps: Stamps,
    /// Rank fixed by the originating verified quorum, even after a roll.
    faulty: usize,
    /// Minimum policy floor already applied to `folded`.
    policy_floor: ClockBounds,
    /// Exact log positions where entries carrying this witness were sealed, each once.
    carried_at: Vec<u64>,
}

impl Unfolded {
    fn carry(&mut self, at: Lsn) {
        if signed_time_step::new_mark(&self.carried_at, at.0) { self.carried_at.push(at.0); }
    }

    /// Returns `folded` strengthened under `self.policy_floor ∪ required_floor` if a stricter
    /// clock policy installed before sealing; never shrinks `self.policy_floor`.
    fn folded_under(&self, required_floor: ClockBounds) -> FoldedWitness {
        let floor = if required_floor.is_valid() { required_floor } else { ClockBounds::DEFAULT };
        let effective = self.policy_floor.union(floor).unwrap_or(floor);
        if effective == self.policy_floor {
            return self.folded.clone();
        }
        FoldedWitness::from_stamps_with_bounds(self.folded.through, &self.stamps, self.faulty, effective)
    }

    /// The round an idle Beacon carries. An append asks under no nonce, which its votes may also spell as the zero nonce.
    /// The opening has one form for both, so the round takes the one a reader decodes.
    fn round(&self) -> rtdb_frame_evidence::frame_header::IdleRound {
        let stamps = Stamps { nonce: self.stamps.nonce.filter(|nonce| *nonce != ZERO_NONCE), ..self.stamps.clone() };
        rtdb_frame_evidence::frame_header::IdleRound { through: self.folded.through, stamps }
    }
}

impl WitnessedTime {
    pub fn new() -> Self {
        Self::default()
    }

    /// Consume only the original verified packet. Neither a settlement
    /// without acknowledgements nor replay has the evidence for this step.
    pub(crate) fn observe_verified(
        &self, append: VerifiedAppend, bounds: ClockBounds,
    ) -> (VerifiedPacket, Stamps, Vec<BatchSeal>) {
        let through = append.end();
        let faulty = append.replication().clock_fault_tolerance();
        let (receipt, stamps, links) = append.into_evidence();
        self.witnessed(through, stamps.clone(), faulty, bounds);
        (receipt, stamps, links)
    }

    /// Records `stamps` from the append its quorum acknowledged through `through`,
    /// widening ONCE under `bounds` into a [`FoldedWitness`] / [`DurableTimeFact`].
    ///
    /// The lower bound never falls: a keeper whose clock lags a later quorum's
    /// cannot take back an instant an earlier quorum already witnessed.
    fn witnessed(&self, through: Lsn, stamps: Stamps, faulty: usize, bounds: ClockBounds) {
        let policy_floor = if bounds.is_valid() { bounds } else { ClockBounds::DEFAULT };
        let raw_now = TimeWitness::of(stamps.stamps.iter().map(|stamp| stamp.at_us));
        let folded = FoldedWitness::from_stamps_with_bounds(through, &stamps, faulty, policy_floor);
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let merged_fact = match state.latest {
            Some(prev) => prev.durable_fact().max_floor(folded.durable_fact()),
            None => folded.durable_fact(),
        };
        let held = state.latest.and_then(LatestWitness::online_raw).map(|prev| (prev.lo, prev.hi));
        let (lo, hi) = witness_step::joined(held, (raw_now.lo, raw_now.hi));
        let merged_raw = TimeWitness { lo, hi };
        state.latest = Some(LatestWitness::Online { fact: merged_fact, raw: merged_raw });
        state.unfolded.push(Unfolded {
            folded,
            stamps,
            faulty,
            policy_floor,
            carried_at: Vec::new(),
        });
    }

    /// The verified entries at `from..=through` committed: the witnesses carried by any entry in that range are folded.
    pub fn committed(&self, from: Lsn, through: Lsn) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.retain(|unfolded| {
            signed_time_step::pending_after_commit(carried_marks::covers(&unfolded.carried_at, from.0, through.0))
        });
    }

    /// Clears `at` as a carrying position when a frame sealed at `at` does not fold pending witnesses
    /// (such as `RootPublish`), so a stale marker from a withdrawn attempt at `at` cannot clear them on commit.
    pub fn uncarry(&self, at: Lsn) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for unfolded in &mut state.unfolded {
            unfolded.carried_at.retain(|&mark| signed_time_step::keep_after_uncarry(mark, at.0));
        }
    }

    /// Drops uncommitted carrying markers strictly above `head` after a definite rewind or aborted preparation,
    /// preserving every pending witness so it folds into a later carrying frame.
    pub fn discard_carried_above(&self, head: Lsn) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for unfolded in &mut state.unfolded {
            unfolded.carried_at.retain(|&mark| signed_time_step::keep_at_head(mark, head.0));
        }
    }

    /// Whether any verified append witness has not yet been confirmed folded into a committed entry.
    pub fn has_unfolded(&self) -> bool {
        signed_time_step::has_pending(self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).unfolded.len())
    }

    /// Reconciles pending witness state after authoritative fenced recovery has replayed the committed log.
    ///
    /// Removes only pending witnesses whose `through` position was independently observed folded in a recovered
    /// committed entry (including all rounds carried by an idle Beacon), never pruning by `through <= head`.
    /// Clears stale uncommitted carrying markers on every surviving witness, and monotonically raises the
    /// retained floor to the later of `replayed` and `head`, as [`Self::resume`] does.
    pub fn settle_recovered(
        &self,
        confirmed_folded_through: &std::collections::BTreeSet<Lsn>,
        replayed: Option<DurableTimeFact>,
        head: Option<WitnessedLower>,
    ) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.retain(|unfolded| {
            signed_time_step::pending_after_recovery(confirmed_folded_through.contains(&unfolded.folded.through))
        });
        for unfolded in &mut state.unfolded {
            unfolded.carried_at.clear();
        }
        state.raise(replayed_floor(replayed, head));
    }

    /// Resumes from what a replay knows of time: `replayed`, the newest already-widened durable fact among the frames that it
    /// read, and `head`, the bound that the head folded. A replay from a later root read fewer frames and may miss the first
    /// one, never the second. So the later of the two is taken, and no decision depends on where the replay began. Without an
    /// append of this writer it is stored as [`LatestWitness::Replayed`] (offline evidence, never online).
    pub fn resume(&self, replayed: Option<DurableTimeFact>, head: Option<WitnessedLower>) {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).raise(replayed_floor(replayed, head));
    }

    /// The witnesses an entry sealed at `at` folds: every one no committed entry carries yet.
    pub fn unfolded(&self, at: Lsn) -> Vec<FoldedWitness> {
        self.carry_unfolded(at, |unfolded| unfolded.folded.clone())
    }

    /// The witnesses an entry sealed at `at` folds, strengthened under `policy_floor` if a stricter
    /// clock policy installed before sealing.
    pub fn unfolded_under(&self, at: Lsn, policy_floor: ClockBounds) -> Vec<FoldedWitness> {
        self.carry_unfolded(at, |unfolded| unfolded.folded_under(policy_floor))
    }

    pub(crate) fn peek_unfolded_rounds(&self) -> Vec<rtdb_frame_evidence::frame_header::IdleRound> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter().map(Unfolded::round).collect()
    }

    pub(crate) fn mark_unfolded_carried(&self, at: Lsn, throughs: &[Lsn]) {
        if !signed_time_step::has_carry_targets(throughs.len()) {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for unfolded in &mut state.unfolded {
            if throughs.contains(&unfolded.folded.through) {
                unfolded.carry(at);
            }
        }
    }

    fn carry_unfolded<T>(&self, at: Lsn, carry: impl Fn(&Unfolded) -> T) -> Vec<T> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unfolded.iter_mut().map(|unfolded| {
            unfolded.carry(at);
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

    /// The newest already-widened true-time lower bound among witnesses no committed entry carries yet,
    /// strengthened under `policy_floor` if a stricter clock policy installed before sealing.
    /// Callers MUST NOT subtract `max_ahead_us` again.
    pub fn pending_lower_under(&self, policy_floor: ClockBounds) -> Option<SafeLowerBound> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .unfolded
            .iter()
            .map(|unfolded| unfolded.folded_under(policy_floor).safe_lower())
            .reduce(SafeLowerBound::max_floor)
    }

    /// The FIFO has just folded a verified packet into the pending set. Recompute
    /// its live lower bound from those signed answers if policy widened before Apply.
    /// The historical maximum may have come from replay or a narrower policy.
    pub(crate) fn latest_pending_under(&self, floor: ClockBounds) -> Option<(SafeLowerBound, TimeWitness)> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let last = state.unfolded.last()?;
        let raw = state.latest?.online_raw()?;
        Some((last.folded_under(floor).safe_lower(), raw))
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
        assert_eq!(latest.durable_fact().safe_upper_us(), None, "one fast keeper decides it, so no reader gets it");
    }

    #[test]
    fn a_lagging_quorum_never_inverts_the_latest_interval() {
        let time = WitnessedTime::new();
        let bounds = ClockBounds::EXACT;
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 2_000, 2_200), 1, bounds);
        time.witnessed(Lsn(5), test_stamps(Lsn(5), 900, 1_300), 1, bounds);
        let latest = time.latest().unwrap();
        assert_eq!(latest.safe_lower().as_micros(), 2_000);
        let raw = latest.online_raw().unwrap();
        assert!(raw.lo <= raw.hi);
    }

    #[test]
    fn witnesses_of_appends_that_committed_back_to_back_all_fold_each_naming_its_own_position() {
        let time = WitnessedTime::new();
        let bounds = ClockBounds::EXACT;
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 1_000, 1_200), 1, bounds);
        time.witnessed(Lsn(6), test_stamps(Lsn(6), 1_500, 1_900), 1, bounds);
        let folded = time.unfolded(Lsn(7));
        assert_eq!(
            folded.iter().map(|folded| (folded.through, folded.wire_bounds().unwrap().1)).collect::<Vec<_>>(),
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
        time.resume(Some(persisted), None);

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

    #[test]
    fn a_replay_that_misses_the_newest_fact_goes_on_from_the_bound_of_the_head() {
        let head = Some(WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(50_000_000)));
        let fact = |lower| DurableTimeFact::from_persisted(lower, Some(lower + 1), ClockBounds::DEFAULT);
        let lower = |time: &WitnessedTime| time.latest_safe_lower().map(SafeLowerBound::as_micros);
        for known in [None, fact(40_000_000), fact(50_000_000)] {
            let opened = WitnessedTime::new();
            opened.resume(known, head);
            assert_eq!(lower(&opened), Some(50_000_000));
            assert!(!opened.latest().unwrap().is_online());

            let recovered = WitnessedTime::new();
            recovered.settle_recovered(&std::collections::BTreeSet::new(), known, head);
            assert_eq!(lower(&recovered), Some(50_000_000));
        }
        // An append that came before the replay is raised too, and stays an online observation.
        let appended = WitnessedTime::new();
        appended.witnessed(Lsn(4), test_stamps(Lsn(4), 10_000_000, 10_200_000), 1, ClockBounds::DEFAULT);
        appended.resume(None, head);
        assert_eq!(lower(&appended), Some(50_000_000));
        assert!(appended.latest().unwrap().is_online());

        let unknown = WitnessedTime::new();
        unknown.resume(None, None);
        assert_eq!(unknown.latest(), None);
    }

    #[test]
    fn uncarry_and_discard_carried_above_preserve_pending_witnesses_across_non_folding_retries() {
        let time = WitnessedTime::new();
        let bounds = ClockBounds::DEFAULT;
        time.witnessed(Lsn(4), test_stamps(Lsn(4), 10_000_000, 10_200_000), 1, bounds);

        // Carried by the second physical group at Lsn(6), not by group 1 at Lsn(5).
        assert_eq!(time.unfolded(Lsn(6)).iter().map(|w| w.through).collect::<Vec<_>>(), vec![Lsn(4)]);
        // Verified group 1 commits at Lsn(5); group 2 fails without calling committed(6, 6).
        time.committed(Lsn(5), Lsn(5));
        assert!(time.has_unfolded());

        // An inverted range never panics or drops pending witnesses.
        time.committed(Lsn(6), Lsn(5));
        assert!(time.has_unfolded());

        // Discarding uncommitted markers above Lsn(5) protects W0 if Lsn(6) is later a RootPublish (fold_witness = false).
        time.discard_carried_above(Lsn(5));
        time.committed(Lsn(6), Lsn(6));
        assert!(time.has_unfolded(), "a non-folding frame at a reused position must not clear W0");

        // Re-carrying at Lsn(7) and then uncarrying at Lsn(7) (RootPublish replacing an aborted capture) also preserves W0.
        assert_eq!(time.unfolded(Lsn(7)).iter().map(|w| w.through).collect::<Vec<_>>(), vec![Lsn(4)]);
        time.uncarry(Lsn(7));
        time.committed(Lsn(7), Lsn(7));
        assert!(time.has_unfolded());

        // A genuine carrying frame at Lsn(8) folds W0 once verified committed.
        assert_eq!(time.unfolded(Lsn(8)).iter().map(|w| w.through).collect::<Vec<_>>(), vec![Lsn(4)]);
        time.committed(Lsn(8), Lsn(8));
        assert!(!time.has_unfolded());
    }

    #[test]
    fn settle_recovered_removes_only_independently_confirmed_folded_witnesses_and_merges_floor() {
        use std::collections::BTreeSet;

        let bounds = ClockBounds::DEFAULT;

        // Branch A: Group 2 at Lsn(6) carrying W0 (Lsn 4) did NOT commit; Group 1 at Lsn(5) produced W1 (Lsn 5).
        let absent = WitnessedTime::new();
        absent.witnessed(Lsn(4), test_stamps(Lsn(4), 10_000_000, 10_200_000), 1, bounds);
        assert_eq!(absent.unfolded(Lsn(6)).len(), 1);
        absent.committed(Lsn(5), Lsn(5));
        absent.witnessed(Lsn(5), test_stamps(Lsn(5), 11_000_000, 11_200_000), 1, bounds);
        absent.settle_recovered(&BTreeSet::new(), None, None);
        // Stale carried_at(6) was cleared, so a non-folding commit at Lsn(6) cannot drop W0 or W1.
        absent.committed(Lsn(6), Lsn(6));
        assert_eq!(
            absent.unfolded(Lsn(7)).iter().map(|w| w.through).collect::<Vec<_>>(),
            vec![Lsn(4), Lsn(5)],
            "both W0 and W1 survive when recovery confirms neither was folded",
        );

        // Branch B: Group 2 at Lsn(6) DID commit carrying W0 (confirmed via replay); W1 (Lsn 5) was never carried.
        let committed = WitnessedTime::new();
        committed.witnessed(Lsn(4), test_stamps(Lsn(4), 10_000_000, 10_200_000), 1, bounds);
        assert_eq!(committed.unfolded(Lsn(6)).len(), 1);
        committed.committed(Lsn(5), Lsn(5));
        committed.witnessed(Lsn(5), test_stamps(Lsn(5), 11_000_000, 11_200_000), 1, bounds);
        let higher = DurableTimeFact::from_persisted(20_000_000, Some(22_000_000), bounds).unwrap();
        committed.settle_recovered(&BTreeSet::from([Lsn(4)]), Some(higher), None);
        assert_eq!(
            committed.unfolded(Lsn(7)).iter().map(|w| w.through).collect::<Vec<_>>(),
            vec![Lsn(5)],
            "only independently confirmed W0 is removed; uncarried W1 at Lsn(5) is preserved",
        );
        let latest = committed.latest().expect("latest witness retained");
        assert!(latest.is_online(), "merging a replayed floor keeps online provenance intact");
        assert_eq!(latest.safe_lower().as_micros(), 20_000_000);

        // Cold WitnessedTime with no prior online witness stays Replayed when merging a recovered floor.
        let cold = WitnessedTime::new();
        cold.settle_recovered(&BTreeSet::new(), Some(higher), None);
        let replayed = cold.latest().expect("replayed floor recorded");
        assert!(!replayed.is_online(), "replayed recovery floor must never forge Online provenance");
        assert_eq!(replayed.safe_lower().as_micros(), 20_000_000);
    }

    #[test]
    fn insufficient_answers_cannot_advance_a_floor_from_raw_samples() {
        let stamps = test_stamps(Lsn(4), 10_000_000, 12_000_000);
        let folded = FoldedWitness::from_stamps_with_bounds(Lsn(4), &stamps, 2, ClockBounds::DEFAULT);
        assert_eq!(folded.safe_lower().as_micros(), i64::MIN);
    }

    #[test]
    fn tightening_preserves_each_original_rank_through_fold_and_reload() {
        let time = WitnessedTime::new();
        let wider = ClockBounds::DEFAULT;
        for (pos, faulty) in [(4, 1), (5, 0)] {
            let at = Lsn(pos);
            time.witnessed(at, test_stamps(at, 10_000_000, 12_000_000), faulty, ClockBounds::EXACT);
        }
        let folded = time.unfolded_under(Lsn(6), wider);
        for (item, expected) in folded.iter().zip([8_500_000, 10_500_000]) {
            let (lo, hi) = item.wire_bounds().unwrap();
            let restored = FoldedWitness::from_persisted(item.through, lo, hi).unwrap();
            assert_eq!(restored.safe_lower().as_micros(), expected);
        }
        assert_eq!(folded.len(), 2);
        assert_eq!(time.pending_lower_under(wider).unwrap().as_micros(), 10_500_000);
    }

    #[test]
    fn unfolded_under_and_pending_lower_under_strengthen_for_stricter_policy_floor_before_seal() {
        let time = WitnessedTime::new();
        let initial = ClockBounds::DEFAULT; // behind = 500ms, ahead = 1.5s
        let stricter = ClockBounds::new(2_000_000, 4_000_000, 500).unwrap();
        let narrower = ClockBounds::new(100_000, 100_000, 50).unwrap();

        time.witnessed(Lsn(4), test_stamps(Lsn(4), 10_000_000, 10_200_000), 1, initial);
        assert_eq!(time.pending_lower().map(SafeLowerBound::as_micros), Some(8_500_000));
        assert_eq!(time.pending_lower_under(stricter).map(SafeLowerBound::as_micros), Some(6_000_000));
        assert_eq!(time.pending_lower_under(narrower).map(SafeLowerBound::as_micros), Some(8_500_000));

        assert_eq!(time.latest_pending_under(stricter).unwrap().0.as_micros(), 6_000_000);
        let strengthened = time.unfolded_under(Lsn(5), stricter);
        assert_eq!(strengthened.len(), 1);
        assert_eq!(strengthened[0].through, Lsn(4));
        assert_eq!(strengthened[0].safe_lower().as_micros(), 6_000_000);
        assert_eq!(strengthened[0].wire_bounds(), Some((6_000_000, 12_200_000)));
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
        SignedPosition::sign(&identities.issue(keeper, zone), logkeeper_contract::StoreIncarnation::volatile(keeper), segment, PositionState::Open,
            through, [7; 32], time, ClockBounds::EXACT, [0; 32]).unwrap()
    }).collect();
    Stamps { segment, nonce: None, stamps }
}
