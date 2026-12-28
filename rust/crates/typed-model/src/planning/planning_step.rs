//! Admission of rejected alternatives on a physical access receipt.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum rejected alternatives in a `PlanReceipt` (matches `planning::MAX_REJECTED_ALTERNATIVES`).
pub const MAX_REJECTED_ALTERNATIVES: usize = 8;
/// Checks whether `PlanReceipt::push_rejected` should append a candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current_len < MAX_REJECTED_ALTERNATIVES && !already_contains),
))]
pub fn receipt_push_admitted(current_len: usize, already_contains: bool) -> bool {
    current_len < MAX_REJECTED_ALTERNATIVES && !already_contains
}

/// Checks whether a rejected candidate fits its receipt domain and does not contradict `chosen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            domain_compat
            && (!same_strategy || (chosen_is_ordered_seek && reason_is_cost_or_budget))
        ),
))]
pub fn may_reject_candidate(
    domain_compat: bool,
    same_strategy: bool,
    chosen_is_ordered_seek: bool,
    reason_is_cost_or_budget: bool,
) -> bool {
    domain_compat && (!same_strategy || (chosen_is_ordered_seek && reason_is_cost_or_budget))
}
