#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
const PPM: u128 = 1_000_000;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn withheld_decision(
        cut: nat, applied: nat, erase_at: nat, now: int, due: int, inherited: bool,
    ) -> bool {
        now >= due && (inherited || cut < erase_at || applied < erase_at)
    }

    pub open spec fn inherited_bound_spec(bound: nat, fork_at: nat) -> nat {
        if bound <= fork_at + 1 { bound } else { fork_at + 1 }
    }

    pub open spec fn rearm_due_spec(previous: int, candidate: int) -> int {
        if previous >= candidate { previous } else { candidate }
    }

    pub open spec fn arm_timely_spec(elapsed_ns: nat, budget_ns_scaled: nat) -> bool {
        elapsed_ns * 1000000 <= budget_ns_scaled
    }

    pub open spec fn publication_tag_spec(current: nat, generation: nat, dirty: bool) -> nat {
        if current != generation { 1 } else if dirty { 2 } else { 0 }
    }

    pub open spec fn receipt_order_spec(erase_at: nat, rotation_cut: nat, receipt_at: nat) -> bool {
        erase_at <= rotation_cut && rotation_cut < receipt_at
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == withheld_decision(cut as nat, applied as nat, erase_at as nat, now as int, due as int, inherited),
))]
pub fn should_withhold(
    cut: u64,
    applied: u64,
    erase_at: u64,
    now: i64,
    due: i64,
    inherited: bool,
) -> bool {
    now >= due && (inherited || cut < erase_at || applied < erase_at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as nat == inherited_bound_spec(bound as nat, fork_at as nat),
))]
pub fn inherited_bound(bound: u64, fork_at: u64) -> u64 {
    if bound <= fork_at { bound } else { fork_at + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == rearm_due_spec(previous as int, candidate as int),
))]
pub(crate) fn rearm_due(previous: i64, candidate: i64) -> i64 {
    if previous >= candidate {
        previous
    } else {
        candidate
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == arm_timely_spec(elapsed_ns as nat, budget_ns_scaled as nat),
))]
pub(crate) fn arm_timely(elapsed_ns: u64, budget_ns_scaled: u128) -> bool {
    (elapsed_ns as u128) * PPM <= budget_ns_scaled
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PublicationDecision {
    Admissible,
    Stale,
    Tainted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (match out {
        PublicationDecision::Admissible => 0nat,
        PublicationDecision::Stale => 1nat,
        PublicationDecision::Tainted => 2nat,
    }) == publication_tag_spec(current as nat, generation as nat, dirty),
))]
pub(crate) fn classify_publication(
    current: u64,
    generation: u64,
    dirty: bool,
) -> PublicationDecision {
    if current != generation {
        PublicationDecision::Stale
    } else if dirty {
        PublicationDecision::Tainted
    } else {
        PublicationDecision::Admissible
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == receipt_order_spec(erase_at as nat, rotation_cut as nat, receipt_at as nat),
))]
pub(crate) fn receipt_is_after_rotation(erase_at: u64, rotation_cut: u64, receipt_at: u64) -> bool {
    erase_at <= rotation_cut && rotation_cut < receipt_at
}

#[cfg(not(verus_keep_ghost))]
pub mod decide;

#[cfg(not(verus_keep_ghost))]
pub mod state;

#[cfg(not(verus_keep_ghost))]
pub mod arm;

#[cfg(not(verus_keep_ghost))]
pub mod rotation;

#[cfg(not(verus_keep_ghost))]
pub mod clip;

#[cfg(not(verus_keep_ghost))]
pub mod receipt;

#[cfg(not(verus_keep_ghost))]
pub mod disposal;

#[cfg(not(verus_keep_ghost))]
pub mod inherit;

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests;

pub mod settlement;
