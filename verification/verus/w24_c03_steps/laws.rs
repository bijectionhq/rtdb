//! Composition laws for the decisions of the six production callers.

use crate::{control_step, head_access_step as floors, leaving_step, read_reservation_step};
use crate::head_access_step::FloorCut;
use crate::rules_step::{Mapped, changed_child, changed_pair, highest_column};
use vstd::prelude::*;

verus! {

/// The bytes that lead from the start of a range to its end pass on the charge that the range was admitted under.
proof fn an_admitted_range_is_read_whole(start: u64, end: u64, received: usize, reserved: usize)
    requires
        read_reservation_step::span(start, end) == Some(reserved as u64),
        start + received == end,
    ensures read_reservation_step::whole(received, reserved),
{
}

fn a_retired_floor_is_below_every_bound(database: FloorCut, cap: FloorCut, birth: Option<FloorCut>) {
    let floor = floors::incarnation_floor(database, Some(cap), birth);
    assert(floor.position <= database.position);
    assert(floor.position <= cap.position);
    assert(birth matches Some(bound) ==> floor.position <= bound.position);
    assert(floor == database || floor == cap || birth == Some(floor));
}

/// Equal positions retain the first witness. Only the position is independent of traversal order.
fn the_lowest_birth_ignores_the_order_of_children(first: FloorCut, second: FloorCut) {
    let a = floors::lowest_birth(Some(first), second);
    let b = floors::lowest_birth(Some(second), first);
    assert(a.position == b.position);
    assert(first.position == second.position ==> a == first && b == second);
    assert(first.position != second.position ==> a == b);
}

fn room_for_a_retired_incarnation_always_leaves_a_live_slot(count: usize, maximum: usize) {
    let retired = floors::fits_survey(floors::Survey::Retired(count), maximum);
    let targets = floors::fits_survey(floors::Survey::Targets(count), maximum);
    assert(retired ==> targets);
    assert(retired ==> count < usize::MAX);
    assert(count == maximum ==> targets && !retired);
}

/// A break that is over, or that another one followed, never counts for the one that was asked about.
proof fn only_the_same_break_stands(now: u64, asked: u64, lasted: u64)
    ensures leaving_step::still(Some((now, lasted)), asked) is Some <==> now == asked,
{
}

/// Reusing one input does not suppress a change on the other side or exchange the children.
fn a_rebuilt_operator_holds_what_the_rewrite_gave<T>(a: &T, b: &T, same_a: bool, same_b: bool) {
    let left = changed_child(Mapped { child: a, reused: same_a });
    let right = changed_child(Mapped { child: b, reused: same_b });
    let both = changed_pair(Mapped { child: a, reused: same_a }, Mapped { child: b, reused: same_b });
    assert((both is None) <==> (left is None && right is None));
    assert(!same_a ==> left == Some(a) && both == Some((a, b)));
    assert(!same_b ==> right == Some(b) && both == Some((a, b)));
}

fn the_highest_id_ignores_the_order_of_names(prior: u32, field: u32, reference: u32) {
    let a = highest_column(prior, field);
    let b = highest_column(prior, reference);
    let fields_first = highest_column(a, reference);
    let refs_first = highest_column(b, field);
    assert(fields_first == refs_first);
    assert(fields_first >= field && fields_first >= reference && fields_first >= prior);
    assert(fields_first == u32::MAX <==> prior == u32::MAX || field == u32::MAX || reference == u32::MAX);
}

/// A member that moved to another address holds another seat.
proof fn a_moved_member_is_not_on_its_seat(tag: bool, instance: bool)
    ensures !control_step::seat(tag, instance, false),
{
}

}
