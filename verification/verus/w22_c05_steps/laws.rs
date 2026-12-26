//! Laws over the bounds of spatial joins, ended uploads, spatial requests, moved bounds, held copies and operator names.

use crate::{held_copies_step, movement, operator_step, unrooted_step};
use crate::selection::{Predicate, rankable, within_radius};
use crate::spatial_read_step::{DistanceKind, distance_request};
use vstd::prelude::*;

verus! {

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
