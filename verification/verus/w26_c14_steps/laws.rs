//! Composition across the decisions made by each read or fold.

use crate::{
    awaited_births_step as births, declared_integers_step as integers, ended_labels_step as labels,
    head_look_step as head, page_note_step as page, simplify_step as span,
};
use vstd::prelude::*;

verus! {

proof fn expired_reviews_leave_the_gauge(delta: int, lifetime: i64, replaced: bool)
    requires lifetime > 0, delta >= lifetime,
    ensures !births::retained(replaced, births::current(births::clamped(delta), lifetime)),
{
}

proof fn the_oldest_age_ignores_iteration_order(previous: i64, a: i64, b: i64)
    ensures births::older(births::older(previous, a), b) == births::older(births::older(previous, b), a),
{
}

proof fn a_scoped_client_uses_the_requested_bucket<'a, T, E>(bucket: &'a str, region: &'a str, scope: T)
    ensures head::client_for::<T, E>(Ok(scope), head::destination(bucket, region)) == Ok((scope, bucket)),
{
}

proof fn binding_preserves_a_decode_error<'a, T, E>(bucket: &'a str, region: &'a str, error: E)
    ensures head::advanced::<T, E>(Err(error), head::destination(bucket, region)) == Err(error),
{
}

proof fn each_candidate_is_strictly_inside_the_span(first: int, last: int, offset: int)
    requires 0 <= offset < span::interior(first, last),
    ensures span::splittable(first, last), first < span::original(first, offset) < last,
{
}

proof fn splitting_removes_exactly_the_winner(first: int, last: int, offset: int)
    requires 0 <= offset < span::interior(first, last),
    ensures span::interior(first, span::original(first, offset))
        + span::interior(span::original(first, offset), last) + 1 == span::interior(first, last),
{
}

/// Every enumerated offset names a split in the original run.
/// The two children partition the remaining candidates and inherit the parent's cap.
fn split_at_a_candidate<T: Copy>(first: usize, last: usize, offset: usize, cap: T)
    requires offset < span::interior(first as int, last as int),
{
    let active = span::has_interior(first, last);
    assert(active);
    let count = span::interior_count(first, last);
    let start = span::interior_start(first);
    let winner = span::source_index(first, offset);
    assert(start + count == last);
    assert(winner == start + offset);
    let (left, right) = span::children(first, winner, last, cap);
    assert(left.0 == first && left.1 == right.0 && right.1 == last);
    assert(left.2 == cap && right.2 == cap);
    assert(span::interior(left.0 as int, left.1 as int) == offset);
    assert(span::interior(right.0 as int, right.1 as int) + 1 + offset == count);
}

proof fn bigint_wins_over_every_short_leg(width: u8)
    requires integers::narrow(width),
    ensures integers::wider(integers::bits(false, false, false, true), width),
        !integers::wider(width, integers::bits(false, false, false, true)),
{
}

proof fn a_cover_is_distinct_from_an_omitted_edit<T>(event: T)
    ensures labels::edit(false, labels::source(event, false)) == Some(None),
        labels::edit(true, labels::source(event, true)) == None,
{
}

proof fn an_unknown_label_skips_only_named_versions(named: bool)
    ensures labels::needed(true, named, true) == !named, labels::needed(true, named, false),
{
}

proof fn the_first_remaining_cell_is_included(lo: u64, hi: u64, first: u64)
    requires lo <= first <= hi,
    ensures page::stop(1, Some(first)) == Some(first), page::clipped(lo, hi, first) == Some((lo, first)),
{
}

proof fn clipping_twice_keeps_the_earlier_limit(lo: u64, hi: u64, a: u64, b: u64)
    ensures page::clipped(lo, page::upper(hi, a), b) == page::clipped(lo, hi, page::upper(a, b)),
{
}

}
