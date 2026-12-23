//! Laws of the ranges of a footprint, over the functions that build, widen and ask it.

use crate::{count::{count, counted}, cover::{clipped, contains, covers, descending, is_separated, merged, paired, reversed, separated, sharing}, lex, span::{ends_above, lies_in}};
use vstd::prelude::*;

verus! {

type Range = (Vec<u8>, Vec<u8>);

/// READ-COVER-1: a key that one range of a read holds is found in the footprint of that read.
fn a_key_that_was_read_is_found(ranges: Vec<Range>, at: Ghost<int>, key: &[u8])
    requires descending(ranges@), 0 <= at@ < ranges@.len(), lies_in(ranges@[at@], key@),
{
    proof { assert(covers(ranges@, key@)); }
    let footprint = merged(ranges);
    let found = contains(&footprint, key);
    assert(found);
}

/// READ-COVER-2: a key that no range of a read holds is not found, so its commit restarts nothing.
fn a_key_that_was_not_read_is_not_found(ranges: Vec<Range>, key: &[u8])
    requires descending(ranges@), !covers(ranges@, key@),
{
    let footprint = merged(ranges);
    let found = contains(&footprint, key);
    assert(!found);
}

/// READ-COVER-3: a footprint that was made smaller to fit its witness still finds each key that it found before.
fn a_smaller_footprint_finds_no_less<F: Fn(&Range, &Range) -> bool>(back: Vec<Range>, joins: F, key: &[u8])
    requires
        separated(reversed(back@)),
        covers(back@, key@),
        forall|left: &Range, right: &Range| #[trigger] call_requires(joins, (left, right)),
{
    let smaller = paired(back, joins);
    let found = contains(&smaller, key);
    assert(found);
}

/// READ-COVER-4: a key of a place that a footprint holds lies in one of the ranges for which the reader is registered at that place.
fn a_held_key_of_a_place_is_registered(ranges: &[Range], place: &Range, at: Ghost<int>, key: &[u8])
    requires
        separated(ranges@), 0 <= at@ < ranges@.len(),
        lies_in(ranges@[at@], key@), lies_in(*place, key@),
{
    let (first, end) = sharing(ranges, place);
    assert(first <= at@ < end);
}

/// READ-COVER-5: a stored list that is taken as it is finds exactly the keys of its ranges.
fn a_stored_list_is_read_right(ranges: &[Range], key: &[u8])
{
    if is_separated(ranges) {
        let found = contains(ranges, key);
        assert(found == covers(ranges@, key@));
    }
}

/// READ-COVER-6: an answer that pauses at `next` and the answer that goes on from there depend together on each key of the
/// ranges, and the first one depends on `next` itself.
fn a_paused_answer_and_its_continuation_miss_no_key(ranges: &[Range], next: Vec<u8>, through: Vec<u8>, key: Ghost<Seq<u8>>)
    requires ends_above(through@, next@), covers(ranges@, key@),
{
    let ghost (at, end) = (next@, through@);
    let first = clipped(ranges, &(Vec::new(), through));
    let rest = clipped(ranges, &(next, Vec::new()));
    proof {
        let none = Seq::<u8>::empty();
        lex::order(none, key@);
        assert(!lex::before(key@, none));
        assert(!lex::before(at, none));
        if lex::before(key@, at) && end.len() > 0 { lex::transitive(key@, at, end); }
        assert(covers(first@, key@) || covers(rest@, key@));
        assert(covers(ranges@, at) ==> covers(first@, at));
    }
}

/// READ-COVER-7: the entries of one commit give the same sum in either order, and two that undo each other leave it as it was.
fn a_sum_does_not_ask_for_the_order(total: i128, ranges: &[Range], one: (&[u8], bool, i64), other: (&[u8], bool, i64))
    requires separated(ranges@),
{
    let ghost both = counted(ranges@, one.0@, one.1, one.2) + counted(ranges@, other.0@, other.1, other.2);
    if let (Some(left), Some(right)) = (count(total, ranges, one.0, one.1, one.2), count(total, ranges, other.0, other.1, other.2)) {
        if let (Some(first), Some(second)) = (count(left, ranges, other.0, other.1, other.2), count(right, ranges, one.0, one.1, one.2)) {
            assert(first == second);
            assert(both == 0 <==> first == total);
        }
    }
}

}
