// What pages say together, and why a dropped row is not missed.

use crate::whole_answer::*;
use crate::group_limits::*;
use crate::group_page_step::{Misshapen, misshapen, pages, resumption};
use vstd::prelude::*;

verus! {

/// Count and extrema use the same integer domain across pages. Only a finished sum may be narrow.
fn signed_measure_domains(value: i64, fragment: bool) {
    let term = integer_term(value);
    let count = accepts(Operation::Count, term, fragment);
    let sum = accepts(Operation::Sum, term, fragment);
    let extreme = accepts(Operation::Extreme, term, fragment);
    assert(count <==> value >= 0);
    assert(sum == !fragment);
    assert(extreme);
}

/// If the whole count fits, splitting a fragment cannot introduce an intermediate overflow.
fn two_count_pages_fit_together(held: u64, first: u64, second: u64)
    requires held + first + second <= u64::MAX,
{
    let prefix = merge_count(held, first);
    let both = merge_count(first, second);
    assert(prefix.is_some() && both.is_some());
    let split = merge_count(prefix.unwrap(), second);
    let joined = merge_count(held, both.unwrap());
    assert(split.is_some() && split == joined);
}

/// Checking the order once suffices for every group and fragment of the declared width.
fn accepted_terms_address_each_group(order: &[GroupOrder], width: (usize, usize), keys: usize, measures: usize) {
    if first_invalid(order, width.0, width.1).is_none() && matches_width(keys, measures, width) {
        assert forall|i: int| 0 <= i < order@.len() implies addresses(#[trigger] order@[i], keys, measures) by {}
    }
}

/// A bad order term wins even when the group also has the wrong width.
/// An admitted comparison indexes only columns present in this group.
fn group_order_refusal(order: &[GroupOrder], width: (usize, usize), keys: usize, measures: usize) {
    let bad = first_invalid(order, width.0, width.1);
    let shared = matches_width(keys, measures, width);
    let issue = misshapen(bad.is_none(), shared);
    match issue {
        Some(Misshapen::Term) => assert(bad is Some),
        Some(Misshapen::Arity) => assert(bad is None && (keys != width.0 || measures != width.1)),
        None => {
            assert(keys == width.0 && measures == width.1);
            assert forall|i: int| 0 <= i < order@.len() implies addresses(#[trigger] order@[i], keys, measures) by {}
        }
    }
}

/// The byte split and continuation of group_page_properties use the same permission.
fn group_resumption_requires_a_clear_cut(pending: bool) {
    let paged = pages(pending);
    let next = resumption(paged);
    assert((next is Forbidden) == pending);
    assert((next is Recomputes) == paged);
}

/// When the charged slots fit, the bytes returned plus the bytes kept are the whole charge.
fn a_commit_retains_the_new_slots_once(pending: u64, replaced: u64, added: u64)
    requires added <= pending + replaced <= u64::MAX,
{
    let returned = released(pending, replaced, added);
    assert(returned + added == pending + replaced);
}

/// Seeking the last delivered key resumes exactly at the exclusive end, with no repeat or gap.
fn resuming_uses_the_last_key(len: usize, from: Position, size: usize, next_size: usize)
    requires size > 0, next_size > 0,
{
    if let Some((_, end, Some(last))) = positioned_page(len, from, size) {
        let next = positioned_page(len, Position::After(Some(last)), next_size);
        assert(next.is_some());
        let (start, stop, _) = next.unwrap();
        assert(start == end && stop > start);
    }
}

/// WHOLE-ANSWER-1: the page behind a page starts where that one ended, and it has a row.
fn the_next_page_goes_on(len: usize, start: usize, size: usize)
    requires start <= len, size > 0,
{
    let (end, more) = page(len, start, size);
    if more {
        let (last, _) = page(len, end, size);
        assert(start < end < last <= len);
    } else {
        assert(end == len);
    }
}

/// WHOLE-ANSWER-2: a new row moves no other one forward. So a row above the limit stays above it, and it is dropped for good.
proof fn a_new_row_moves_none_forward(copies: Seq<u64>, place: int, new: u64, row: int)
    requires 0 <= place <= copies.len(), 0 <= row <= copies.len(),
    ensures
        row <= place ==> ahead(copies.insert(place, new), row) == ahead(copies, row),
        row >= place ==> ahead(copies.insert(place, new), row + 1) == ahead(copies, row) + new,
    decreases row,
{
    let after = copies.insert(place, new);
    if row > 0 { a_new_row_moves_none_forward(copies, place, new, row - 1); }
    if row <= place && row > 0 { assert(after[row - 1] == copies[row - 1]); }
    if row >= place {
        assert(after[place] == new);
        if row > place { assert(after[row] == copies[row - 1]); }
        assert(ahead(after, row + 1) == ahead(after, row) + after[row]);
    }
}

/// WHOLE-ANSWER-3: the rank of a row that is kept does not change where the last one is dropped.
proof fn a_dropped_row_changes_no_rank(copies: Seq<u64>, row: int)
    requires 0 <= row < copies.len(),
    ensures ahead(copies.drop_last(), row) == ahead(copies, row),
    decreases row,
{
    if row > 0 {
        a_dropped_row_changes_no_rank(copies, row - 1);
        assert(copies.drop_last()[row - 1] == copies[row - 1]);
    }
}

}
