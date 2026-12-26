//! Composition laws for the steps mounted by this area.

use crate::{asked_dues_step, change_feed_step, decimal_text_step, ipc_decimal_step, readings_step, terminal_segments_step};
use vstd::prelude::*;

verus! {

fn ipc_width_is_an_integral_number_of_coefficient_bytes(width: i32) {
    let fits = ipc_decimal_step::supported_width(width);
    let wire = ipc_decimal_step::wire_width(width);
    assert(fits == (wire is Some));
    if let Some(bits) = wire {
        assert(bits == width && bits % 8 == 0);
        assert(bits / 8 == 4 || bits / 8 == 8 || bits / 8 == 16 || bits / 8 == 32);
    }
}

fn nesting_stops_at_the_first_excess_level(depth: usize) {
    let admitted = ipc_decimal_step::depth_allowed(depth);
    let child = ipc_decimal_step::child_depth(depth);
    assert(child is Some <==> admitted && depth != 64);
    if let Some(next) = child {
        let fits = ipc_decimal_step::depth_allowed(next);
        assert(fits && next == depth + 1);
    }
}

fn a_restricted_reader_cannot_open_a_raw_feed() {
    let public = change_feed_step::raw_feed(change_feed_step::Audience::PublicOnly);
    let scoped = change_feed_step::raw_feed(change_feed_step::Audience::Scoped);
    let whole = change_feed_step::raw_feed(change_feed_step::Audience::Unrestricted);
    assert(!public && !scoped && whole);
}

fn observations_never_bypass_release(event: change_feed_step::Event) {
    let release = change_feed_step::requires_release(event);
    assert(!release ==> !(event is Page || event is WitnessInvalidated || event is Restored
        || event is FloorsAdvanced || event is RetainedFloorAdvanced));
    assert(event is Refusal || event is CursorAcknowledged || event is AuthorityEnded ==> !release);
}

fn a_long_padding_run_is_always_scientific(length: usize, scale: i32)
    requires scale - length > 5,
{
    let form = decimal_text_step::layout(length, scale);
    assert(form is Scientific);
}

proof fn ordinary_fraction_has_bounded_padding(length: int, scale: int)
    requires length > 0, decimal_text_step::ordinary(scale, decimal_text_step::exponent(length, scale)),
    ensures scale - length <= 5,
{
}



proof fn a_released_page_never_projects_as_a_control<T>(reply: T)
    ensures
        change_feed_step::unguarded(change_feed_step::Frame::Control(reply)) == Some(reply),
        change_feed_step::unguarded(change_feed_step::Frame::<T>::Released) is None,
{
}

proof fn naming_preserves_extent_but_does_not_supply_genesis<T>(segment: T, id: u128, base: u64)
    ensures
        terminal_segments_step::coordinates(terminal_segments_step::Evidence::Observed { segment, id, base })
            == terminal_segments_step::coordinates(terminal_segments_step::Evidence::<T>::Named { id, base }),
        terminal_segments_step::description(terminal_segments_step::Evidence::<T>::Named { id, base }) is None,
{
}

proof fn either_end_reports_the_same_birth(parent: usize, child: usize)
    ensures readings_step::edge(parent, child, readings_step::Relative::Child)
        == readings_step::edge(child, parent, readings_step::Relative::Parent),
{
}

proof fn replacing_a_reading_keeps_the_slot_visited<T>(first: T, second: T)
    ensures
        readings_step::reading(Some(Some(first))) is Some,
        readings_step::reading(Some(Some(second))) == Some(second),
{
}

proof fn remote_work_is_bounded_even_at_the_edges(works: usize, limit: usize)
    ensures
        !asked_dues_step::remote_request_spec(true, works, limit),
        !asked_dues_step::remote_request_spec(false, 0, limit),
        !asked_dues_step::remote_request_spec(false, works, 0),
        (limit > 0) ==> asked_dues_step::remote_request_spec(false, limit, limit),
{
}

proof fn live_dues_cannot_skip_their_route_or_founder(routed: bool, local: bool, same: bool)
    ensures
        asked_dues_step::self_end_spec(if routed { None } else { Some(local) }) == (!routed && local),
        asked_dues_step::relative_permitted_spec(asked_dues_step::Kinship::Compared(same)) == same,
        asked_dues_step::relative_permitted_spec(asked_dues_step::Kinship::Disposed),
{
}

proof fn only_covered_work_can_skip_an_unresolved_review()
    ensures
        asked_dues_step::may_review(asked_dues_step::Review::Covered),
        !asked_dues_step::may_review(asked_dues_step::Review::Family(false)),
        !asked_dues_step::may_review(asked_dues_step::Review::WithoutBirth(None)),
        !asked_dues_step::may_review(asked_dues_step::Review::WithoutBirth(Some(false))),
{
}

proof fn disposal_requires_a_local_terminal_observation(own: bool, terminal: bool, birth: bool)
    requires asked_dues_step::gone(if asked_dues_step::ended(own, terminal) { Some(birth) } else { None }),
    ensures own && terminal && !birth,
        asked_dues_step::may_review(asked_dues_step::Review::WithoutBirth(Some(terminal))),
{
}

}
