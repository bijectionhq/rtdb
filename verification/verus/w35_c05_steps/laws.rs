//! Composition laws for bounds of a distance, the replay of a MANIFEST and the walk over ended bounds.

use crate::{
    bound_reclaim_w35_step::is_first_live, float::{in_order, number}, manifest_w35_step::rest,
    predicates_w35_step::{lifted, spans_gap},
};
use vstd::prelude::*;

verus! {

/// A bound that no distance is below stays one once it is lifted to 0.
proof fn a_lifted_bound_passes_no_distance(bound: f64, out: f64, distance: f64)
    requires lifted(bound, out), bound.ieee_le(distance), 0.0f64.ieee_le(distance),
    ensures out.ieee_le(distance),
{
}

/// Boxes that lie apart by a gap lie within every greater one, so the wider of two gaps serves for both.
proof fn a_greater_gap_spans_as_well(from: f64, to: f64, gap: f64, wider: f64)
    requires spans_gap(from, to, gap), gap.ieee_le(wider),
    ensures spans_gap(from, to, wider),
{
    let between = choose|between: f64| #[trigger] crate::float::less(from, to, between) && (number(between) ==> between.ieee_le(gap));
    if number(between) {
        in_order(between, gap, wider);
    }
    assert(crate::float::less(from, to, between));
}

/// Each record that a replay takes leaves less to read, so the replay ends, and it ends exactly at the end.
proof fn a_replay_comes_to_its_end(offset: u64, end: u64, left: u64, taken: u64)
    requires rest(offset, end) == Some(left), 1 <= taken <= left,
    ensures
        rest((offset + taken) as u64, end) is None <==> taken == left,
        rest((offset + taken) as u64, end) matches Some(after) ==> after == left - taken,
{
}

/// A page names one key as the next, whoever reads it.
proof fn a_page_has_one_first_live_key<K>(keys: Seq<(K, bool)>, one: Option<usize>, other: Option<usize>)
    requires is_first_live(keys, one), is_first_live(keys, other),
    ensures one == other,
{
    if let Some(at) = one {
        assert(keys[at as int].1);
    }
    if let Some(at) = other {
        assert(keys[at as int].1);
    }
}

/// The keys that the walk passes over on its way to a live one hold no work.
proof fn what_is_passed_over_holds_no_work<K>(keys: Seq<(K, bool)>, at: usize)
    requires is_first_live(keys, Some(at)),
    ensures is_first_live(keys.take(at as int), None),
{
    assert forall|i: int| 0 <= i < keys.take(at as int).len() implies !(#[trigger] keys.take(at as int)[i]).1 by {
        assert(!keys[i].1);
    }
}

}
