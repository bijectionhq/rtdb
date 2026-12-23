//! Laws of the ranges of a footprint, over the functions that build, widen and ask it.

use crate::{cover::{contains, covers, descending, merged, paired, reversed, separated, sharing}, span::lies_in};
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

/// READ-COVER-4: a changed key of a stored part that the read used lies in one of the ranges for which the part is opened.
fn a_changed_key_of_a_part_is_loaded(ranges: &[Range], part: &Range, at: Ghost<int>, key: &[u8])
    requires
        separated(ranges@), 0 <= at@ < ranges@.len(),
        lies_in(ranges@[at@], key@), lies_in(*part, key@),
{
    let (first, end) = sharing(ranges, part);
    assert(first <= at@ < end);
}

}
