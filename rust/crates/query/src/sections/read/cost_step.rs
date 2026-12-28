//! What a seek costs, and what costing its alternatives may still spend.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a planner knew about a candidate's committed window before executing it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Estimate {
    /// The complete signed count of committed entries in the window at the held cut, with erasure and valid time.
    Exact(u64),
    /// No count supports the choice. Never read as zero.
    Withheld(Withheld),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Withheld {
    /// A signed summary was negative or overflowed `u64`.
    Unrepresentable,
    /// The static candidate alone exceeded the speculative range allowance and executed without a count.
    Uncosted,
}

/// Why the executed candidate won.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reason {
    /// A contradictory window or a complete zero count. Nothing cheaper exists.
    CompleteZero,
    /// Least [`super::Cost`] among the costed candidates; ties keep the static preference.
    LeastCost,
    /// No comparison was possible, so the static preference executed.
    StaticOrder,
}

/// An explainable physical choice. Operator telemetry only: not a bound on result bytes, IO or work.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Choice {
    pub estimate: Estimate,
    pub reason: Reason,
    /// Candidates whose complete window was opened and counted, including the winner.
    pub costed: u16,
    /// Candidates never counted: a contradictory window, a static seek executed directly, over the range allowance, after
    /// the byte allowance ran out or after a complete zero.
    /// Both counts saturate independently at the largest reportable value.
    pub uncosted: u16,
    /// Bytes charged to candidates that did not execute. Released before the winner ran; their IO remains spent.
    pub discarded_bytes: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Choice {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.estimate == Estimate::Exact(0),
        out.reason == Reason::CompleteZero,
        out.costed == 0,
        out.uncosted as int == narrow(candidates as int),
        out.discarded_bytes == 0,
    ))]
    pub fn complete_zero(candidates: usize) -> Self {
        Self {
            estimate: Estimate::Exact(0), reason: Reason::CompleteZero, costed: 0,
            uncosted: narrowed(candidates), discarded_bytes: 0,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.estimate == Estimate::Withheld(Withheld::Uncosted),
        out.reason == Reason::StaticOrder,
        out.costed == 0,
        out.uncosted as int == narrow(candidates as int),
        out.discarded_bytes == 0,
    ))]
    pub fn uncosted(candidates: usize) -> Self {
        Self {
            estimate: Estimate::Withheld(Withheld::Uncosted), reason: Reason::StaticOrder, costed: 0,
            uncosted: narrowed(candidates), discarded_bytes: 0,
        }
    }
}

/// What becomes of a speculative step.
pub enum Ended<T, E> {
    Kept(T),
    /// Memory ran out: the step gives back what it charged, and costing ends.
    Released,
    Failed(E),
}

/// Distinct alternatives reported before sanitizing for the reader's scope.
pub(super) enum ScanReceipt {
    WholeTable,
    Seek { higher_cost: bool, exhausted: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.mayCost
pub open spec fn may_cost_spec(exhausted: bool, ranges: usize) -> bool {
    !exhausted && ranges > 0
}

pub open spec fn narrow(count: int) -> int {
    if count > 0xffff { 0xffff } else { count }
}

/// Planning units and fetches. Units are compared first.
pub open spec fn cost(entries: int, ranges: int) -> (int, int) {
    if entries == 0 { (0, 0) } else { (entries + ranges, entries) }
}

/// What is left of `held` without `taken`.
pub open spec fn rest(held: int, taken: int) -> int {
    if held > taken { held - taken } else { 0 }
}

/// The most that may be charged once a step begins.
pub open spec fn cap(charged: int, allowance: int) -> int {
    if charged + allowance > u64::MAX { u64::MAX as int } else { charged + allowance }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == narrow(count as int),
))]
pub(crate) fn narrowed(count: usize) -> u16 {
    if count > 0xffff { 0xffff } else { count as u16 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0 as int, out.1 as int) == cost(entries as int, ranges as int),
))]
pub(crate) fn seek_cost(entries: u64, ranges: u64) -> (u128, u64) {
    if entries == 0 {
        (0, 0)
    } else {
        (entries as u128 + ranges as u128, entries)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == may_cost_spec(exhausted, ranges),
))]
pub(crate) fn may_cost(exhausted: bool, ranges: usize) -> bool {
    !exhausted && ranges != 0
}

/// A complete zero beats even the uncounted windows. Otherwise they were skipped for lack of budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if whole {
        ScanReceipt::WholeTable
    } else {
        ScanReceipt::Seek {
            higher_cost: choice.costed >= 2 || (choice.reason is CompleteZero && choice.uncosted != 0),
            exhausted: !(choice.reason is CompleteZero) && choice.uncosted != 0,
        }
    },
))]
pub(super) fn scan_receipt(whole: bool, choice: &Choice) -> ScanReceipt {
    if whole { return ScanReceipt::WholeTable; }
    let zero = matches!(choice.reason, Reason::CompleteZero);
    let costed = choice.costed;
    let uncosted = choice.uncosted;
    ScanReceipt::Seek {
        higher_cost: costed > 1 || (uncosted > 0 && zero),
        exhausted: uncosted > 0 && !zero,
    }
}

/// The range slots left after a candidate took its own, or none where it may take no slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> !exhausted && width <= ranges,
        out matches Some(left) ==> left + width == ranges,
))]
pub(crate) fn ranges_after(exhausted: bool, ranges: usize, width: usize) -> Option<usize> {
    if exhausted || width > ranges { None } else { Some(ranges - width) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == cap(charged as int, allowance as int),
))]
pub(crate) fn ceiling(charged: u64, allowance: u64) -> u64 {
    if allowance > u64::MAX - charged { u64::MAX } else { charged + allowance }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == rest(held as int, taken as int),
))]
pub(crate) fn without(held: u64, taken: u64) -> u64 {
    if taken >= held { 0 } else { held - taken }
}

/// `memory` says that the step failed because its memory ran out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        step matches Ok(value) ==> out == Ended::<T, E>::Kept(value),
        step is Err && memory ==> out is Released,
        step matches Err(error) ==> (!memory ==> out == Ended::<T, E>::Failed(error)),
))]
pub(crate) fn ended<T, E>(step: Result<T, E>, memory: bool) -> Ended<T, E> {
    match step {
        Ok(value) => Ended::Kept(value),
        Err(error) => if memory { Ended::Released } else { Ended::Failed(error) },
    }
}
