use crate::row_heads::{Head, arranged, first_of, take};
use crate::version_rank::{newer, no_later, one_order};
use vstd::prelude::*;

verus! {

/// LAW ROW-HEADS-1. While a page still stands at a newer version of a row, no older version of the row is read, and no
/// later row before an earlier one.
fn the_newest_version_that_waits_is_read(heads: &mut Vec<Head>, next: Option<Head>) -> (out: Head)
    requires old(heads)@.len() > 0, arranged(old(heads)@),
    ensures
        forall|i: int| 0 <= i < old(heads)@.len() ==> !newer((#[trigger] old(heads)@[i]).rank, out.rank)
            && out.rank.0 <= old(heads)@[i].rank.0,
{
    let ghost before = heads@;
    let out = take(heads, next);
    proof {
        assert forall|i: int| 0 <= i < before.len() implies !newer((#[trigger] before[i]).rank, out.rank)
            && out.rank.0 <= before[i].rank.0 by {
            assert(no_later(out.rank, before[i].rank));
        }
    }
    out
}

/// LAW ROW-HEADS-2. Two rows of the pages never stand level: one page, one place in it, one row.
proof fn two_places_are_two_ranks(a: Head, b: Head)
    requires a.rank.5 != b.rank.5 || a.rank.4 != b.rank.4,
    ensures no_later(a.rank, b.rank) != no_later(b.rank, a.rank),
{
    one_order(a.rank, b.rank, b.rank);
}

}
