// An answer lasts for a pass: what counts for a later root counts for every earlier one.
use crate::announcement::*;
use vstd::prelude::*;

verus! {

/// Every point at or beyond the last complete one vetoes deletion until its catalog rules out this key.
fn a_candidate_requires_a_known_miss(at: u64, complete: Option<u64>, named: Option<bool>) {
    let candidate = can_claim(at, complete);
    let held = point_holds(named);
    assert(candidate && !held ==> named == Some(false));
    assert(!candidate ==> (complete matches Some(whole) && at < whole));
}

/// The announcements were read after a register that named every root up to `newest` or a later one.
proof fn an_answer_counts_for_every_earlier_root(read_for: int, same: bool, newest: int, earlier: int)
    requires
        answer_covers(read_for, same, newest),
        earlier < newest,
    ensures
        answer_covers(read_for, false, earlier),
{
}

/// The search may stop at the first point that a complete one makes void, because it reads the roots from the newest on.
proof fn no_older_point_claims_either(at: int, complete: Option<int>, older: int)
    requires
        !claims_beside(at, complete),
        older <= at,
    ensures
        !claims_beside(older, complete),
{
}

}
