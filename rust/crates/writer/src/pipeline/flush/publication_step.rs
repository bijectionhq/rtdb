//! Publication validity and the retention boundary of a prepared cut.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: writer_burst = RTDB.Writer.Burst.checkRegister
pub open spec fn check_register_spec(same_head: bool, same_limit: bool) -> bool {
    same_limit && same_head
}

// lean-link: writer_burst = RTDB.Writer.Burst.retainedCut
pub open spec fn retained_cut_spec(proposed: u64, current: u64, loss: Option<u64>) -> u64 {
    match loss {
        None => 0,
        Some(cap) => if proposed >= current {
            if proposed <= cap { proposed } else { cap }
        } else if current <= cap { current } else { cap },
    }
}

// lean-link: writer_burst = RTDB.Writer.Burst.samePredecessor
pub open spec fn same_predecessor_spec(through: u64, at: u64, expected_through: u64, expected_at: u64) -> bool {
    at == expected_at && through == expected_through
}

// lean-link: writer_burst = RTDB.Writer.Burst.mustReprepare
pub open spec fn must_reprepare_spec(exact: bool, ordered: bool) -> bool {
    ordered && !exact
}

// lean-link: writer_burst = RTDB.Writer.Burst.jobHeadMatches
pub open spec fn job_head_matches_spec(head: u64, through: u64, same_meta: bool) -> bool {
    same_meta && head == through
}

// lean-link: writer_burst = RTDB.Writer.Burst.boundaryMatches
pub open spec fn boundary_matches_spec(base: u64, first: u64, sealed: u64, end: u64) -> bool {
    sealed == end && first == base
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> check_register_spec(same_head, same_limit),
        out <==> same_head && same_limit,
))]
pub(super) fn check_register(same_head: bool, same_limit: bool) -> bool {
    same_head && same_limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == retained_cut_spec(proposed, current, loss),
        match loss {
            None => out == 0,
            Some(cap) => out <= cap && out <= (if proposed > current { proposed } else { current })
                && (out == cap || (out >= proposed && out >= current)),
        },
))]
pub(super) fn retained_cut(proposed: u64, current: u64, loss: Option<u64>) -> u64 {
    let floor = if proposed > current { proposed } else { current };
    match loss {
        Some(cap) => if cap < floor { cap } else { floor },
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_predecessor_spec(through, at, expected_through, expected_at),
        out <==> through == expected_through && at == expected_at,
))]
pub(super) fn same_predecessor(through: u64, at: u64, expected_through: u64, expected_at: u64) -> bool {
    through == expected_through && at == expected_at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> must_reprepare_spec(exact, ordered),
        out <==> ordered && !exact,
))]
pub(super) fn must_reprepare(exact: bool, ordered: bool) -> bool {
    !exact && ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> job_head_matches_spec(head, through, same_meta),
        out <==> same_meta && head == through,
))]
pub(super) fn job_head_matches(head: u64, through: u64, same_meta: bool) -> bool {
    head == through && same_meta
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> boundary_matches_spec(base, first, sealed, end),
        out <==> sealed == end && first == base,
))]
pub(super) fn boundary_matches(base: u64, first: u64, sealed: u64, end: u64) -> bool {
    base == first && sealed == end
}
