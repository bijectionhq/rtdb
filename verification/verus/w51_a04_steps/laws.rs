//! Restrictions apply to both accelerated routes, and fragments cannot bypass point filtering.

use crate::open_w51_step::{claim_eligible, fragment_eligible, point_eligible, rank_needs_resolution};
use vstd::prelude::*;

verus! {

proof fn restrictions_close_both_paths(nullness_empty: bool, shared: bool, sliced: bool, admission_only: bool)
    ensures
        !point_eligible(nullness_empty, shared, true, sliced),
        !claim_eligible(nullness_empty, true, admission_only),
{
}

proof fn accelerated_read_can_consider_a_claim(nullness_empty: bool, shared: bool, restricted: bool, sliced: bool)
    requires point_eligible(nullness_empty, shared, restricted, sliced),
    ensures claim_eligible(nullness_empty, restricted, false),
        !claim_eligible(nullness_empty, restricted, true),
{
}

proof fn named_points_need_resolution_and_stay_local(
    expires: bool, pushed: bool, predicates: bool, text: bool, partitions: usize, overlays: bool, transaction: bool,
)
    ensures rank_needs_resolution(expires, pushed, predicates, true),
        !fragment_eligible(true, text, partitions, overlays, transaction),
{
}

proof fn a_fragment_needs_one_whole_partition(
    nullness_empty: bool, shared: bool, restricted: bool, sliced: bool,
    points: bool, text: bool, partitions: usize, overlays: bool, transaction: bool,
)
    requires point_eligible(nullness_empty, shared, restricted, sliced),
        fragment_eligible(points, text, partitions, overlays, transaction),
    ensures partitions == 1, !shared, !restricted, !sliced, !points, !text, !overlays, !transaction,
{
}

}
