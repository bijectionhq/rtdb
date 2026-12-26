//! Composition laws for the decisions used by the six production callers.

use crate::{firing_sources_step, members_step::{self, Stated}, prefetch_step, read_set_step, syntax_step, zone_step};
use vstd::prelude::*;

verus! {

/// A known place is terminal for this scan. An erased edit must not hide a matching edit in either order.
fn a_named_edit_requires_the_entry(selected: bool, erased: bool) {
    let first = firing_sources_step::series_edit(None, selected, erased);
    let named = firing_sources_step::series_edit(first, true, false);
    let last = firing_sources_step::series_edit(named, selected, erased);
    assert(named == Some(firing_sources_step::Names::Place));
    assert(last == named);
    if let Some(name) = last {
        let hidden = firing_sources_step::may_count_as_erased(name);
        assert(!hidden);
    }
}

/// Neither kind of count can fall back to the other address when its own is missing.
fn missing_count_address(key: u64, name: u64) {
    let group = read_set_step::fold_source::<u64, u64>(true, None, Some(name));
    let bound = read_set_step::fold_source::<u64, u64>(false, Some(key), None);
    assert(group is Unknown);
    assert(bound is Unknown);
}

/// A receipt stays out of both the counted rows and the ordinary history dependencies.
fn receipts_are_not_counted(iid: u128, versions: usize) {
    let role = read_set_step::role_of(true, false, false, false);
    let history = read_set_step::names_a_row(role, versions);
    let count = read_set_step::counted_row(true, iid);
    assert(!history && count is None);
}

/// Clipping two count reads to one basis gives the same answer in either order.
fn count_windows(history: bool, cut: i64, first: i64, second: i64) {
    let start = prefetch_step::history_from(history, cut);
    let one = prefetch_step::earlier(prefetch_step::earlier(start, first), second);
    let two = prefetch_step::earlier(prefetch_step::earlier(start, second), first);
    assert(one == two);
    assert(one <= first && one <= second && one <= cut);
    assert(history ==> one == i64::MIN);
    assert(!history ==> one == first || one == second || one == cut);
}

/// Versions that take the place of those held answer every question that these answered.
proof fn a_replaced_standing_loses_no_answer(held: Option<i64>, read: i64, asked: i64)
    requires !read_set_step::answers(held, read), read_set_step::answers(held, asked),
    ensures read_set_step::answers(Some(read), asked),
{
}

/// Versions that do not take the place of those held could answer nothing more.
proof fn a_kept_standing_misses_no_answer(held: Option<i64>, read: i64, asked: i64)
    requires read_set_step::answers(held, read), read_set_step::answers(Some(read), asked),
    ensures read_set_step::answers(held, asked),
{
}

/// A control member has no load to weigh, no work to leave and no cache to serve, whatever it states.
proof fn a_control_member_serves_no_data(stated: Stated)
    requires stated.role is Control,
    ensures
        !members_step::weighed(stated.role),
        !members_step::draining(stated),
        !members_step::caching(stated),
{
}

/// Edits of one place are of the same place as each other, so the first one found stands for all.
proof fn edits_of_one_place_agree(reaction: u128, place: Seq<u8>, one: u128, one_place: Seq<u8>, other: u128, other_place: Seq<u8>)
    requires
        firing_sources_step::one_place(one, one_place, reaction, place),
        firing_sources_step::one_place(other, other_place, reaction, place),
    ensures firing_sources_step::one_place(one, one_place, other, other_place),
{
}

/// What can begin the name of a region can also follow in it. A digit can only follow.
proof fn a_region_goes_on_with_what_can_begin_it(byte: u8)
    ensures
        zone_step::letter(byte) ==> zone_step::in_region(byte),
        48 <= byte && byte <= 57 ==> !zone_step::letter(byte) && zone_step::in_region(byte),
{
}

/// The distance between two lengths is the same from either side.
proof fn lengths_are_as_far_apart_from_either_side(left: int, right: int)
    ensures
        syntax_step::apart(left, right) == syntax_step::apart(right, left),
        syntax_step::apart(left, right) >= 0,
{
}

/// The least of three costs does not depend on which of them is asked first.
proof fn the_least_cost_ignores_the_order(one: int, other: int, last: int)
    ensures
        syntax_step::lesser(one, other) == syntax_step::lesser(other, one),
        syntax_step::lesser(syntax_step::lesser(one, other), last) == syntax_step::lesser(one, syntax_step::lesser(other, last)),
{
}

/// Passing over the stars loses no state.
proof fn passing_over_stars_keeps_every_state(states: u128, stars: u128)
    ensures (syntax_step::closed(states, stars) & states) == states,
{
    assert(((states | ((states & stars) << 1u128)) & states) == states) by (bit_vector);
}

/// Without a state left, no later character brings one back.
proof fn a_lost_match_stays_lost(stars: u128, taken: u128)
    ensures syntax_step::closed(syntax_step::stepped(0u128, stars, taken), stars) == 0u128,
{
    assert(((0u128 & stars) | ((0u128 & taken) << 1u128)) == 0u128) by (bit_vector);
    assert((0u128 | ((0u128 & stars) << 1u128)) == 0u128) by (bit_vector);
}

}
