//! Laws of the judge's walk over the entries of one commit, over the functions that take it.

use crate::{count::counted, cover::{covers, separated}, written::{Measure, Written, amount, meets, moved, totalled}};
use vstd::prelude::*;

verus! {

type Range = (Vec<u8>, Vec<u8>);

/// COMMIT-WALK-1: an answer that the judge leaves standing has none of the written keys in its ranges.
fn an_answer_that_stands_was_not_written(ranges: &[Range], written: &[Written<'_>], at: Ghost<int>)
    requires separated(ranges@), 0 <= at@ < written@.len(),
{
    if !meets(ranges, written) {
        assert(!covers(ranges@, written@[at@].key@));
    }
}

proof fn a_joined_commit_moves_by_both(ranges: Seq<Range>, one: Seq<Written<'_>>, other: Seq<Written<'_>>, by: Measure, len: int)
    requires 0 <= len <= other.len(),
    ensures
        moved(ranges, one + other, by, one.len() + len)
            == moved(ranges, one, by, one.len() as int) + moved(ranges, other, by, len),
    decreases len,
{
    reveal(moved);
    if len == 0 {
        a_later_entry_changes_no_earlier_sum(ranges, one, other, by, one.len() as int);
    } else {
        a_joined_commit_moves_by_both(ranges, one, other, by, len - 1);
        assert((one + other)[one.len() + len - 1] == other[len - 1]);
    }
}

proof fn a_later_entry_changes_no_earlier_sum(
    ranges: Seq<Range>, one: Seq<Written<'_>>, other: Seq<Written<'_>>, by: Measure, len: int,
)
    requires 0 <= len <= one.len(),
    ensures moved(ranges, one + other, by, len) == moved(ranges, one, by, len),
    decreases len,
{
    reveal(moved);
    if len > 0 {
        a_later_entry_changes_no_earlier_sum(ranges, one, other, by, len - 1);
        assert((one + other)[len - 1] == one[len - 1]);
    }
}

/// COMMIT-WALK-2: the parts of a commit move a sum by the same amount whichever part is counted first.
proof fn the_parts_of_a_commit_count_in_either_order(
    ranges: Seq<Range>, one: Seq<Written<'_>>, other: Seq<Written<'_>>, by: Measure,
)
    ensures
        moved(ranges, one + other, by, (one + other).len() as int)
            == moved(ranges, other + one, by, (other + one).len() as int),
{
    a_joined_commit_moves_by_both(ranges, one, other, by, other.len() as int);
    a_joined_commit_moves_by_both(ranges, other, one, by, one.len() as int);
}

/// COMMIT-WALK-3: an entry that a commit withdraws and adds again leaves a sum as it was.
fn an_entry_that_comes_back_moves_nothing(total: i128, ranges: &[Range], written: &[Written<'_>], by: Measure)
    requires
        separated(ranges@),
        written@.len() == 2,
        written@[0].key@ == written@[1].key@,
        written@[0].new != written@[1].new,
        amount(written@[0], by) == amount(written@[1], by),
{
    if let Some(sum) = totalled(total, ranges, written, by) {
        proof {
            reveal(moved);
            assert(moved(ranges@, written@, by, 0) == 0);
            assert(moved(ranges@, written@, by, 1)
                == counted(ranges@, written@[0].key@, written@[0].new, amount(written@[0], by)));
            assert(moved(ranges@, written@, by, 2) == moved(ranges@, written@, by, 1)
                + counted(ranges@, written@[1].key@, written@[1].new, amount(written@[1], by)));
        }
        assert(sum == total);
    }
}

}
