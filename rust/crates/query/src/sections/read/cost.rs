//! Physical choice over admitted inputs at one held cut.
//!
//! A choice changes only work. Answers, refusals, evidence and continuations are functions of the admitted declaration and
//! cut, so no choice enters a cursor, seal or answer, and a resumed page may run under another strategy.
//! There are no persisted statistics: every estimate is a signed summary at the held cut, so none can be stale.
//! Staged overlays are never counted and still reach residual evaluation.
//! Only an unrestricted reader's choice is recorded, so counts over rows a scoped reader cannot see never leave the operator.
//!
//! Work has three independent bounds.
//! Costing alternatives draws on [`Speculation`], whose bytes are capped on the read's admission before allocation and
//! released when a costed alternative loses, so speculation never consumes what the winner executes with and never refuses.
//! Intermediate copies (range buffers, retained entries) and the winner's execution are charged to the read's admission.

use rtdb_value::error::{Anomaly, Result};

use rtdb_plan::sections::access::ShownReceipt;
use rtdb_typed_model::{
    algebra::AccessPredicate,
    planning::{PhysicalStrategy, PlanDomain, PlanReceipt, RejectedCandidate, RejectionReason, SelectionBasis},
    seek::prefix::MAX_ORDERED_PREFIXES,
};
use rtdb_budget::admission::Admission;

#[path = "cost_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cost_step;
use cost_step::Ended;

/// Range slots that costing alternatives after the static candidate may examine.
pub const SPECULATIVE_RANGES: usize = MAX_ORDERED_PREFIXES;

/// Bytes that opening alternatives after the static candidate may charge, cumulatively, including those later released.
pub const SPECULATIVE_BYTES: u64 = 1 << 20;

/// What a planner knew about a candidate's committed window before executing it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Estimate {
    /// The complete signed count of committed entries in the window at the held cut, with erasure and valid time.
    Exact(u64),
    /// No count supports the choice. Never read as zero.
    Withheld(Withheld),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Withheld {
    /// A signed summary was negative or overflowed `u64`.
    Unrepresentable,
    /// The static candidate alone exceeded the speculative range allowance and executed without a count.
    Uncosted,
}

/// Why the executed candidate won.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// A contradictory window or a complete zero count. Nothing cheaper exists.
    CompleteZero,
    /// Least [`Cost`] among the costed candidates; ties keep the static preference.
    LeastCost,
    /// No comparison was possible, so the static preference executed.
    StaticOrder,
}

/// An explainable physical choice. Operator telemetry only: not a bound on result bytes, IO or work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Choice {
    pub estimate: Estimate,
    pub reason: Reason,
    /// Candidates whose complete window was opened and counted, including the winner.
    pub costed: u16,
    /// Candidates never counted: a contradictory window, a static seek executed directly, over the range allowance, after
    /// the byte allowance ran out or after a complete zero. `costed + uncosted` is the number of candidates.
    pub uncosted: u16,
    /// Bytes charged to candidates that did not execute. Released before the winner ran; their IO remains spent.
    pub discarded_bytes: u64,
}

impl Choice {
    pub fn complete_zero(candidates: usize) -> Self {
        Self {
            estimate: Estimate::Exact(0), reason: Reason::CompleteZero, costed: 0,
            uncosted: cost_step::narrowed(candidates), discarded_bytes: 0,
        }
    }

    pub fn uncosted(candidates: usize) -> Self {
        Self {
            estimate: Estimate::Withheld(Withheld::Uncosted), reason: Reason::StaticOrder, costed: 0,
            uncosted: cost_step::narrowed(candidates), discarded_bytes: 0,
        }
    }
}

/// Translate an RTDB [`Choice`] from speculative ordered-index
/// costing into a closed, scope-safe [`PlanReceipt`].
pub(super) fn scan_receipt_from_choice(
    choice: &Choice,
    access_predicate: &AccessPredicate,
    allow_cost_alternatives: bool,
    subsumed_by_whole_table: bool,
) -> PlanReceipt {
    let cost_step::ScanReceipt::Seek { higher_cost, exhausted } = cost_step::scan_receipt(
        subsumed_by_whole_table, choice.reason == Reason::CompleteZero, choice.costed, choice.uncosted,
    ) else {
        return PlanReceipt::with_rejected(
            PlanDomain::Scan, PhysicalStrategy::WholeTableScan, SelectionBasis::DeclarativePreference,
            [RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, RejectionReason::HigherEstimatedCost)],
        )
        .sanitize_for_scope(access_predicate, allow_cost_alternatives);
    }
    let basis = match choice.reason {
        Reason::CompleteZero => SelectionBasis::CompleteZero,
        Reason::LeastCost => SelectionBasis::CostEstimated,
        Reason::StaticOrder => SelectionBasis::DeterministicFallback,
    };
    let mut receipt = PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::OrderedIndexSeek, basis);
    if higher_cost {
        receipt.push_rejected(PhysicalStrategy::OrderedIndexSeek, RejectionReason::HigherEstimatedCost);
    }
    if exhausted {
        receipt.push_rejected(PhysicalStrategy::OrderedIndexSeek, RejectionReason::SpeculationBudgetExhausted);
    }
    receipt.sanitize_for_scope(access_predicate, allow_cost_alternatives)
}

/// Planning units with a tie break on fetches. A complete zero is the least cost.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cost {
    units: u128,
    fetches: u64,
}

impl Cost {
    pub const ZERO: Self = Self { units: 0, fetches: 0 };

    /// One unit per range start and one per committed candidate. The tie break favours fewer row fetches.
    pub fn seek(entries: u64, ranges: usize) -> Self {
        let (units, fetches) = cost_step::seek_cost(entries, ranges as u64);
        Self { units, fetches }
    }
}

/// The allowance for costing candidates after the static one, independent of the winner's execution.
#[derive(Debug)]
pub struct Speculation {
    ranges: usize,
    bytes: u64,
    exhausted: bool,
}

impl Default for Speculation {
    fn default() -> Self { Self { ranges: SPECULATIVE_RANGES, bytes: SPECULATIVE_BYTES, exhausted: false } }
}

/// The admission's charged bytes when a speculative step began.
#[must_use]
pub struct Mark(u64);

impl Speculation {
    /// Whether costing may still proceed at all.
    pub fn open(&self) -> bool { cost_step::may_cost(self.exhausted, self.ranges) }

    /// Takes `width` range slots, or leaves them for a narrower candidate.
    pub fn admits_ranges(&mut self, width: usize) -> bool {
        let Some(left) = cost_step::ranges_after(self.exhausted, self.ranges, width) else { return false; };
        self.ranges = left;
        true
    }

    /// Caps further charges at the bytes left, before anything is allocated.
    pub fn begin(&self, budget: &mut impl Admission) -> Mark {
        let before = budget.charged();
        *budget.ceiling() = Some(cost_step::ceiling(before, self.bytes));
        Mark(before)
    }

    /// Lifts the cap. A step the cap or the read's own admission refused releases what it charged and ends costing.
    /// Any other failure propagates. On success, returns the bytes the step charged, all spent from the allowance.
    pub fn end<T>(&mut self, budget: &mut impl Admission, Mark(before): Mark, step: Result<T>) -> Result<Option<(T, u64)>> {
        *budget.ceiling() = None;
        let used = cost_step::without(budget.charged(), before);
        self.bytes = cost_step::without(self.bytes, used);
        let memory = step.as_ref().is_err_and(Anomaly::is_memory_exhausted);
        match cost_step::ended(step, memory) {
            Ended::Kept(value) => Ok(Some((value, used))),
            Ended::Released => {
                budget.release(used);
                self.exhausted = true;
                Ok(None)
            }
            Ended::Failed(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AccessPredicate, Choice, Cost, Estimate, PhysicalStrategy, Reason, RejectedCandidate, RejectionReason,
        SelectionBasis, Speculation, SPECULATIVE_BYTES, SPECULATIVE_RANGES, scan_receipt_from_choice,
    };
    use rtdb_budget::admission::Admission;
    use rtdb_value::error::Result;

    #[derive(Default)]
    struct Ledger { charged: u64, limit: u64, ceiling: Option<u64> }

    impl Admission for Ledger {
        fn admit(&mut self, bytes: u64) -> Result<()> {
            let next = self.charged + bytes;
            if next > self.limit { return Err(rtdb_budget::admission::over_allowance()); }
            self.charged = next;
            Ok(())
        }
        fn charged(&self) -> u64 { self.charged }
        fn release(&mut self, bytes: u64) { self.charged = self.charged.saturating_sub(bytes); }
        fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }
    }

    #[test]
    fn scan_receipts_distinguish_zero_from_budget_exhaustion_and_hide_both_when_scoped() {
        let mut choice = Choice {
            estimate: Estimate::Exact(0), reason: Reason::CompleteZero, costed: 2, uncosted: 1, discarded_bytes: 0,
        };
        let receipt = |choice: &Choice, clear, whole| scan_receipt_from_choice(choice, &AccessPredicate::PUBLIC, clear, whole);
        let higher = RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, RejectionReason::HigherEstimatedCost);
        let budget = RejectedCandidate::new(PhysicalStrategy::OrderedIndexSeek, RejectionReason::SpeculationBudgetExhausted);
        assert_eq!(receipt(&choice, true, false).rejected, vec![higher]);
        assert!(receipt(&choice, false, false).rejected.is_empty());
        choice.estimate = Estimate::Exact(1);
        choice.reason = Reason::LeastCost;
        assert_eq!(receipt(&choice, true, false).rejected, vec![higher, budget]);
        let scoped = receipt(&choice, false, false);
        assert!(scoped.rejected.is_empty());
        assert_eq!(scoped.basis, SelectionBasis::DeterministicFallback);
        let whole = receipt(&choice, true, true);
        assert_eq!(whole.chosen, PhysicalStrategy::WholeTableScan);
        assert_eq!(whole.rejected, vec![higher]);
    }

    #[test]
    fn complete_zero_is_cheapest_and_ties_prefer_fewer_fetches() {
        assert!(Cost::seek(0, 1024) < Cost::seek(1, 0));
        assert!(Cost::seek(2, 42) > Cost::seek(40, 1));
        assert!(Cost::seek(40, 3) < Cost::seek(41, 2));
    }

    #[test]
    fn speculation_is_capped_before_allocation_and_released_on_refusal() {
        let mut budget = Ledger { limit: u64::MAX, ..Ledger::default() };
        budget.charge(10).unwrap();
        let mut speculation = Speculation::default();
        let mark = speculation.begin(&mut budget);
        let step = budget.charge(SPECULATIVE_BYTES - 1).and_then(|()| budget.charge(2));
        assert_eq!(budget.charged(), 10 + SPECULATIVE_BYTES - 1);
        assert!(speculation.end(&mut budget, mark, step).unwrap().is_none());
        assert_eq!(budget.charged(), 10);
        assert_eq!(*budget.ceiling(), None);
        assert!(!speculation.open());
        budget.charge(SPECULATIVE_BYTES * 4).unwrap();
    }

    #[test]
    fn the_read_admission_refusing_an_alternative_keeps_the_incumbent() {
        let mut budget = Ledger { limit: 100, ..Ledger::default() };
        budget.charge(60).unwrap();
        let mut speculation = Speculation::default();
        let mark = speculation.begin(&mut budget);
        let step = budget.charge(30).and_then(|()| budget.charge(30));
        assert!(speculation.end(&mut budget, mark, step).unwrap().is_none());
        assert_eq!(budget.charged(), 60);
        budget.charge(40).unwrap();
    }

    #[test]
    fn spent_speculation_is_cumulative_across_released_losers() {
        let mut budget = Ledger { limit: u64::MAX, ..Ledger::default() };
        let mut speculation = Speculation::default();
        let half = SPECULATIVE_BYTES / 2;
        for _ in 0..2 {
            let mark = speculation.begin(&mut budget);
            let step = budget.charge(half);
            let (_, used) = speculation.end(&mut budget, mark, step).unwrap().unwrap();
            budget.release(used);
        }
        let mark = speculation.begin(&mut budget);
        let step = budget.charge(1);
        assert!(speculation.end(&mut budget, mark, step).unwrap().is_none());
        assert_eq!(budget.charged(), 0);
        let mut ranges = Speculation::default();
        assert!(!ranges.admits_ranges(SPECULATIVE_RANGES + 1));
        assert!(ranges.admits_ranges(SPECULATIVE_RANGES));
        assert!(!ranges.open());
    }
}
