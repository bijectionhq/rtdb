//! How point constraints interact with index populations, fragments and series witnesses.

use vstd::prelude::*;

verus! {

proof fn named_points_keep_their_filter(no_null_tests: bool, restricted: bool, expiry: bool, pushdowns: bool, predicates: bool, text: bool)
    requires scan::claim_allowed(no_null_tests, restricted),
    ensures
        !restricted,
        scan::filtered(expiry, pushdowns, predicates, true),
        !scan::whole_scan(true, text),
{
}

proof fn unfiltered_claim_can_split_without_text(expiry: bool, pushdowns: bool, predicates: bool, points: bool)
    requires !scan::filtered(expiry, pushdowns, predicates, points),
    ensures scan::whole_scan(points, false),
{
}

proof fn an_undelivered_witness_needs_its_winner(point: bool, streaming: bool)
    requires series::needs_row(false, point, true),
    ensures point, !series::can_resume(point, streaming),
{
}

proof fn a_covered_replay_needs_no_range_rows(more: bool)
    ensures series::done_with_cover(true, more), !series::needs_row(false, false, true),
{
}

}
