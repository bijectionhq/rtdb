//! Laws over the bounds of spatial joins, ended uploads, spatial requests, moved bounds, held copies and operator names.

use crate::{held_copies_step, movement, operator_step, unrooted_step};
use crate::spatial_join_step::{LeftPage, LeftRank, Scope, join_fault, nearest_fault, nearest_page};
use crate::selection::{Predicate, rankable, within_radius};
use crate::spatial_read_step::{DistanceKind, distance_request};
use vstd::prelude::*;

verus! {

/// A request cannot rely on the index default, even if its default happens to be exact.
fn an_admitted_left_rank_is_explicit(
    rank: LeftRank, limit: u32, embedded: bool, rows: u32, per: u32, cap: u32, radius: u64,
    scope: Scope, cursor: Option<(u32, bool)>,
) {
    let source = nearest_page(rank, limit, embedded);
    let issue = nearest_fault(source, rows, per, cap, radius, scope, cursor);
    if let None = issue {
        assert(rank is Text || rank is Spatial || rank is ExactVector);
        assert(!embedded && 0 < limit <= rows);
        assert(source == LeftPage::Ranked(limit));
    }
}

/// An admitted nearest request supplies an exact left page and admits a complete response of equal lengths.
fn a_sound_nearest_read_has_a_left_page(
    left: LeftPage, rows: u32, per: u32, cap: u32, radius: u64, scope: Scope, cursor: Option<(u32, bool)>, hits: usize,
) {
    let issue = nearest_fault(left, rows, per, cap, radius, scope, cursor);
    if let None = issue {
        assert(!scope.section_cursor && !scope.left_membership && !scope.right_membership);
        assert(cursor is None || cursor == Some((0u32, false)));
        assert(left is Ranked);
        if let LeftPage::Ranked(limit) = left {
            let valid = crate::admission::valid_distance(radius);
            let accepted = crate::admission::admits_nearest_join_bounds(true, limit, rows, per, cap, valid, hits, hits);
            assert(accepted);
        }
    }
}

/// Widening the pair ceiling leaves all the other checks and the position in the left page unchanged.
fn a_wider_ceiling_keeps_a_sound_join(
    limit: u32, ceiling: u32, wider: u32, distance: Option<u64>, scope: Scope, skip: Option<u32>, rows: u32,
) {
    let first = join_fault(limit, ceiling, distance, scope, skip, rows);
    let second = join_fault(limit, wider, distance, scope, skip, rows);
    assert(ceiling <= wider && first is None ==> second is None);
    assert(first is None ==> (skip matches Some(done) ==> done < rows));
}

/// The registered epoch only grows, so an upload whose writer has ended never counts as live again.
proof fn an_ended_epoch_stays_ended(epoch: u64, registered: u64, later: u64, lapsed: bool)
    requires unrooted_step::over(epoch, registered, false), registered <= later,
    ensures unrooted_step::over(epoch, later, lapsed),
{
}

/// The next look of a pass does not depend on the order in which it reads the uploads.
proof fn the_next_look_ignores_the_order_of_uploads(held: Option<i64>, one: i64, other: i64)
    ensures
        unrooted_step::sooner(Some(unrooted_step::sooner(held, one)), other)
            == unrooted_step::sooner(Some(unrooted_step::sooner(held, other)), one),
{
}

/// A supplied radius can only produce a distance predicate and cannot change its limit.
fn only_a_read_by_distance_takes_a_radius(kind: DistanceKind, radius: f64, reported_center: bool) {
    let request = distance_request(kind, Some(radius), reported_center);
    if let Ok(accepted) = request {
        assert(!(kind is Other));
        assert(accepted is Some);
        assert(accepted == Some(Predicate::Nearest { radius_m: Some(radius), reported_center })
            || (!reported_center && accepted == Some(Predicate::WithinDistance(radius))));
    }
}

/// Removing the radius preserves every score, including its value and eligibility.
fn a_radius_only_narrows_a_nearest_read(
    measured: Option<f64>, accuracy: Option<Option<f64>>, reported_center: bool, radius: f64,
)
    requires crate::float::ieee(),
{
    if rankable(accuracy, reported_center) {
        let bounded = within_radius(measured, Some(radius));
        let unlimited = within_radius(measured, None);
        if let Some(score) = bounded {
            assert(unlimited == Some(score));
            assert(score.ieee_le(radius));
            assert(accuracy is None || reported_center);
        }
    }
}

/// A row whose range has an end moves its quantity by nothing in the long run.
proof fn a_row_that_ends_takes_back_what_it_moved(changes: Seq<(i64, i128)>)
    requires changes.len() == 2, changes[1].1 == -changes[0].1,
    ensures movement::level(changes, 2) == 0,
{
    assert(movement::level(changes, 0) == 0);
    assert(movement::level(changes, 1) == changes[0].1);
}

/// The size of a plan does not depend on the order in which its copies are counted.
proof fn a_plan_ignores_the_order_of_copies(one: nat, other: nat, more: nat)
    ensures
        held_copies_step::capped(held_copies_step::capped((one + other) as int) + more)
            == held_copies_step::capped(held_copies_step::capped((one + more) as int) + other),
{
}

/// More units never make the removal of a copy count for less.
proof fn more_units_never_lower_a_removal(units: nat, more: nat)
    requires units <= more,
    ensures held_copies_step::bounded((3 + 2 * units) as int) <= held_copies_step::bounded((3 + 2 * more) as int),
{
}

/// The protocol of a connection is the name of no process, and no two of the shorter names are alike.
proof fn reserved_names_stay_apart(name: Seq<u8>)
    ensures
        operator_step::names_h2(name) ==> !operator_step::names_process(name),
        operator_step::names_node(name) ==> !operator_step::names_worker(name) && !operator_step::names_follower(name),
{
}

}
