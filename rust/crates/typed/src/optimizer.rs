//! Physical choice over admitted inputs at one held cut.
//!
//! A choice changes only work. Answers, refusals, evidence and continuations are functions of the admitted declaration and
//! cut, so no choice enters a cursor, seal or answer, and a resumed page may run under another strategy.
//! There are no persisted statistics: every estimate is a signed summary at the held cut, so none can be stale.
//! Staged overlays are never counted and still reach residual evaluation.
//! Only an unrestricted reader's choice is recorded, so counts over rows a scoped reader cannot see never leave the operator.
//! Equality join access ([`crate::planning::probe_access`]) adapts to truncation its own reads observe and takes no estimate.
//!
//! Work has three independent bounds.
//! Costing alternatives draws on [`Speculation`], whose bytes are capped on the read's admission before allocation and
//! released when a costed alternative loses, so speculation never consumes what the winner executes with and never refuses.
//! Intermediate copies (range buffers, retained entries) and the winner's execution are charged to the read's admission.

use rtdb_value::error::{Anomaly, BusyKind, Code, Kind, Result};

use crate::{read::Admission, seek::MAX_ORDERED_PREFIXES};

#[path = "optimizer_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod optimizer_step;
use optimizer_step::Ended;

/// Refusal of a charge past the ceiling a speculative step set on the read's admission.
pub const SPECULATION_ALLOWANCE: Code = Code::new("rtdb.typed/speculation-allowance", Kind::Busy(BusyKind::ResourceExhausted));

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
            uncosted: optimizer_step::narrowed(candidates), discarded_bytes: 0,
        }
    }

    pub fn uncosted(candidates: usize) -> Self {
        Self {
            estimate: Estimate::Withheld(Withheld::Uncosted), reason: Reason::StaticOrder, costed: 0,
            uncosted: optimizer_step::narrowed(candidates), discarded_bytes: 0,
        }
    }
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
        let (units, fetches) = optimizer_step::seek_cost(entries, ranges as u64);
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
    pub fn open(&self) -> bool { optimizer_step::may_cost(self.exhausted, self.ranges) }

    /// Takes `width` range slots, or leaves them for a narrower candidate.
    pub fn admits_ranges(&mut self, width: usize) -> bool {
        let Some(left) = optimizer_step::ranges_after(self.exhausted, self.ranges, width) else { return false; };
        self.ranges = left;
        true
    }

    /// Caps further charges at the bytes left, before anything is allocated.
    pub fn begin(&self, budget: &mut impl Admission) -> Mark {
        let before = budget.charged();
        *budget.ceiling() = Some(optimizer_step::ceiling(before, self.bytes));
        Mark(before)
    }

    /// Lifts the cap. A step the cap or the read's own admission refused releases what it charged and ends costing.
    /// Any other failure propagates. On success, returns the bytes the step charged, all spent from the allowance.
    pub fn end<T>(&mut self, budget: &mut impl Admission, Mark(before): Mark, step: Result<T>) -> Result<Option<(T, u64)>> {
        *budget.ceiling() = None;
        let used = optimizer_step::without(budget.charged(), before);
        self.bytes = optimizer_step::without(self.bytes, used);
        let memory = step.as_ref().is_err_and(Anomaly::is_memory_exhausted);
        match optimizer_step::ended(step, memory) {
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

/// The refusal a capped admission returns, with nothing charged.
pub fn over_allowance() -> Anomaly {
    Anomaly::from_code(SPECULATION_ALLOWANCE, "Costing an alternative exceeds the speculative allowance")
}

#[cfg(test)]
mod tests {
    use super::{Cost, Speculation, SPECULATIVE_BYTES, SPECULATIVE_RANGES};
    use crate::read::Admission;
    use rtdb_value::error::Result;

    #[derive(Default)]
    struct Ledger { charged: u64, limit: u64, ceiling: Option<u64> }

    impl Admission for Ledger {
        fn admit(&mut self, bytes: u64) -> Result<()> {
            let next = self.charged + bytes;
            if next > self.limit { return Err(super::over_allowance()); }
            self.charged = next;
            Ok(())
        }
        fn charged(&self) -> u64 { self.charged }
        fn release(&mut self, bytes: u64) { self.charged = self.charged.saturating_sub(bytes); }
        fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }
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
