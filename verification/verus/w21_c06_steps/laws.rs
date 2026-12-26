//! Composition laws for the decisions used by the six production callers.

use crate::{believed_step, envelope_step, local_step, predicate_step, text_step};
use vstd::prelude::*;

verus! {

fn a_size_is_capped_only_where_it_has_no_address(held: usize, stride: usize) {
    let count = believed_step::grown_by(held);
    let bytes = believed_step::scratch_bytes(count, stride);
    assert(held == 0 ==> bytes == stride);
    assert(held > 0 && held * stride <= usize::MAX ==> bytes == held * stride);
    assert(held * stride > usize::MAX ==> bytes == usize::MAX);
}

fn an_open_row_has_the_least_position(other: Option<u64>, inherits: bool) {
    let open = believed_step::position_of(None);
    let known = believed_step::position_of(other);
    let least = believed_step::earlier_settled(known, open);
    let from = believed_step::archive_floor(inherits, Some(least));
    assert(from == 0);
}

fn each_check_looks_further(ordered: bool, located: usize, next: usize) {
    let check = believed_step::checks_prefix(ordered, located, next);
    let after = believed_step::next_check(next);
    assert(check ==> ordered && located == next);
    assert(check && 0 < located < usize::MAX ==> located < after);
    assert(check && located == usize::MAX ==> after == usize::MAX);
}

/// A null on the left decides a concatenation, whatever the right operand is.
proof fn a_null_decides_before_the_right_operand(right: Option<bool>)
    ensures text_step::joined(Some(false), right) is Null,
{
}

/// LIKE and NOT LIKE never give the same answer to one match.
proof fn a_negated_like_is_the_other_answer(matched: bool)
    ensures text_step::answered(matched, true) != text_step::answered(matched, false),
{
}

/// No certificate that the authority signs lets its holder sign another, and only that of a process answers as a server.
proof fn a_leaf_never_issues(process: bool)
    ensures
        !local_step::issues(local_step::leaf(process)),
        local_step::serves(local_step::leaf(process)) == process,
{
}

/// A predicate that holds too many terms stays refused, however many more are counted.
proof fn no_count_comes_back_into_bounds(terms: usize, most: usize)
    requires terms > most,
    ensures predicate_step::one_more(terms) > most,
{
}

/// A pool places nothing once each live node is draining, and each more draining node leaves it no more room.
proof fn draining_never_adds_room(live: u32, draining: u32, more: u32)
    requires draining <= more,
    ensures
        envelope_step::placeable(live, more) <= envelope_step::placeable(live, draining),
        envelope_step::placeable(live, live) == 0,
{
}

/// The lowest rate of three nodes does not depend on the order in which they are read.
proof fn the_lowest_rate_ignores_the_order_of_nodes(one: u64, other: u64, third: u64)
    ensures
        envelope_step::lower(one, other) == envelope_step::lower(other, one),
        envelope_step::lower(envelope_step::lower(one, other), third)
            == envelope_step::lower(one, envelope_step::lower(other, third)),
{
}

/// A writer that puts one submit in each append takes as many submits as it appends.
proof fn one_submit_in_each_append_gives_the_rate(appends: u64, scale: u64)
    requires scale > 0,
    ensures envelope_step::whole_submits(appends, scale, scale) == appends,
{
    vstd::arithmetic::div_mod::lemma_div_by_multiple(appends as int, scale as int);
}

}
