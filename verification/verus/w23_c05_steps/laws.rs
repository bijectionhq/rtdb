//! Composition laws for the decisions used by the six production callers.

use crate::error_step::{self, WriteEnd};
use crate::mutation_plans_step;
use crate::node_assembly_step::{self, BuiltIn};
use crate::opened_step::{append_entry, bottom_up, earlier, root};
use crate::prepared_step::{added, grown};
use crate::selection::{Predicate, rankable, within_radius};
use crate::spatial_read_step::{ArgumentFault, DistanceKind, distance_request, is_readable, reference_bytes, reference_growth};
use crate::utm_step;
use vstd::prelude::*;

verus! {

/// Selecting the last entry after an append recovers the parent and all of its edges.
/// A self-reference or forward edge invalidates an otherwise ordered table.
fn the_new_parent_is_the_root<E>(entries: &mut Vec<(E, Vec<usize>)>, parent: E, edges: Vec<usize>)
    requires bottom_up(old(entries)@),
    ensures
        bottom_up(final(entries)@) <==> earlier(edges@, old(entries)@.len() as int),
        final(entries)@.len() == old(entries)@.len() + 1,
{
    let at = append_entry(entries, parent, edges);
    let top = root(entries.len());
    assert(top == at);
    assert(entries@[top as int] == (parent, edges));
}

/// A bounded nearest read keeps the exact radius and reserves both indexes.
fn nearest_takes_every_sound_radius(radius: f64, reported_center: bool, point: bool) {
    let request = distance_request(DistanceKind::Nearest, Some(radius), reported_center);
    assert(request == Ok(Some(Predicate::Nearest { radius_m: Some(radius), reported_center })));
    if let Ok(Some(predicate)) = request {
        let indexes = predicate.reference_indexes();
        let accepts = predicate.accepts_origin(point);
        assert(indexes == (true, true));
        assert(accepts == point);
    }
}

/// A center request takes precedence over an unexpected radius, even for an unknown name.
fn a_plain_predicate_takes_nothing(radius: Option<f64>, center: bool) {
    let request = distance_request(DistanceKind::Other, radius, center);
    assert(request == Ok(None) <==> !center && radius is None);
    assert(request == Err(ArgumentFault::UnexpectedCenter) <==> center);
    assert(request == Err(ArgumentFault::UnexpectedRadius) <==> !center && radius is Some);
}

/// A ranked observation must be a point with center permission, even for unknown accuracy.
fn a_radius_adds_no_row(
    measured: Option<f64>, accuracy: Option<Option<f64>>, center: bool, point: bool, radius: f64,
)
    requires crate::float::ieee(),
{
    if is_readable(accuracy, point) && rankable(accuracy, center) {
        let bounded = within_radius(measured, Some(radius));
        let unbounded = within_radius(measured, None);
        if let Some(distance) = bounded {
            assert(unbounded == Some(distance));
            assert(distance.ieee_le(radius));
            assert(accuracy is Some ==> point && center);
        }
    }
}

/// The reservation covers either single index even when the sum saturates.
fn an_index_more_reserves_no_less(points: usize, segments: usize) {
    let both = reference_bytes(Some(points), Some(segments));
    let only_points = reference_bytes(Some(points), None);
    let only_segments = reference_bytes(None, Some(segments));
    assert(both >= only_points && both >= only_segments);
    assert(points + segments <= usize::MAX ==> both == only_points + only_segments);
}

/// Both preparation steps are monotone, so settlement can subtract the old charge exactly once.
fn settlement_accounts_for_both_indexes(before: usize, points: usize, segments: usize, width: usize) {
    let indexed = added(before, points);
    assert(indexed >= before);
    let after = grown(indexed, segments, width);
    let growth = reference_growth(before, after);
    assert(before + growth == after);
    assert(before + points <= usize::MAX && indexed + segments * width <= usize::MAX
        ==> growth == points + segments * width);
}

/// The meridians of neighbouring zones are six degrees apart, so two zones never share one.
proof fn zones_have_their_own_meridians(one: int, other: int)
    ensures
        utm_step::meridian(one + 1) - utm_step::meridian(one) == 6,
        utm_step::meridian(one) == utm_step::meridian(other) ==> one == other,
{
}

/// No bits are those of zero and of a number above it, so the equator and the pole itself lie on no northern side.
proof fn zero_is_not_positive(bits: u64)
    ensures !(utm_step::is_pole_spec(bits) && utm_step::is_north_spec(bits)),
{
}

/// The two polar grids mirror each other.
proof fn the_poles_mirror_each_other(north: bool)
    ensures utm_step::sense(north) == -utm_step::sense(!north),
{
}

/// A failure told as one after the change is always in doubt: it is no denial, or it is a request without an answer.
proof fn a_failure_after_the_change_is_in_doubt()
    ensures
        error_step::open_end(WriteEnd::Local { denied: false }),
        error_step::open_end(WriteEnd::Unanswered),
{
}

/// The halves of a failed upload may be judged in either order, and a refused half takes no doubt away.
proof fn doubt_ignores_the_order_of_the_halves(upload: bool, abort: bool)
    ensures
        error_step::open_end(WriteEnd::Aborted { upload, abort })
            == error_step::open_end(WriteEnd::Aborted { upload: abort, abort: upload }),
        error_step::open_end(WriteEnd::Aborted { upload, abort: false })
            == error_step::open_end(WriteEnd::Judged { may_have_applied: upload }),
{
}

/// No two plug-ins share a place, so none is registered twice.
proof fn plugins_have_their_own_places(one: BuiltIn, other: BuiltIn)
    ensures
        0 <= node_assembly_step::plugin_place(one) < 4,
        node_assembly_step::plugin_place(one) == node_assembly_step::plugin_place(other) ==> one == other,
{
}

/// No two plug-ins share a place among the functions.
proof fn scalars_have_their_own_places(one: BuiltIn, other: BuiltIn)
    requires node_assembly_step::scalars_place(one) is Some,
    ensures node_assembly_step::scalars_place(one) == node_assembly_step::scalars_place(other) ==> one == other,
{
}

/// A cache within its limit is within it after every new plan, when one makes way exactly where `makes_way` says so.
proof fn the_cache_keeps_its_limit(held: int, maximum: int, present: bool)
    requires 0 <= held <= maximum, 0 < maximum,
    ensures mutation_plans_step::held_after(held, present, held >= maximum && !present) <= maximum,
{
}

}
