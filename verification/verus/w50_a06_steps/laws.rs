//! How point constraints interact with index populations, fragments and series witnesses.

use crate::open_w51_step::{claim_eligible, fragment_eligible, rank_needs_resolution};
use crate::series_w50_step::{can_resume, done_with_cover, needs_row};
use vstd::prelude::*;

verus! {

proof fn named_points_keep_their_filter(
    no_null_tests: bool, restricted: bool, admission_only: bool,
    expiry: bool, pushdowns: bool, predicates: bool, text: bool,
)
    requires claim_eligible(no_null_tests, restricted, admission_only),
    ensures
        !restricted && !admission_only,
        rank_needs_resolution(expiry, pushdowns, predicates, true),
        !fragment_eligible(true, text, 1, false, false),
{
}

proof fn unfiltered_claim_can_split_without_text(expiry: bool, pushdowns: bool, predicates: bool, points: bool)
    requires !rank_needs_resolution(expiry, pushdowns, predicates, points),
    ensures fragment_eligible(points, false, 1, false, false),
{
}

proof fn an_undelivered_witness_needs_its_winner(point: bool, streaming: bool)
    requires needs_row(false, point, true),
    ensures point, !can_resume(point, streaming),
{
}

proof fn a_covered_replay_needs_no_range_rows(more: bool)
    ensures done_with_cover(true, more), !needs_row(false, false, true),
{
}

}
