use crate::row_heads::{Head, arranged, first_of, take};
use crate::source_step::{in_order, on_path};
use crate::version_rank::{RowRank, newer, no_later, one_order, precedes};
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

/// The two checks in check_page_order supply the path bounds and the neighbour premise of ROW-HEADS-3.
fn page_accepts_rank(previous: Option<RowRank>, current: RowRank, lower: u128, upper: u128) -> (accepted: bool)
    ensures accepted == (lower <= current.0 <= upper
        && (previous matches Some(prior) ==> no_later(prior, current))),
{
    if !on_path(current.0, lower, upper) { return false; }
    let before = match previous {
        None => None,
        Some(prior) => Some(precedes(current, prior)),
    };
    in_order(before)
}

/// LAW ROW-HEADS-3. Where no row of a page has to be read before its neighbour, the rows of the page stand in the order of
/// a read, and their ids never fall.
proof fn neighbours_order_a_page(ranks: Seq<RowRank>, i: int, j: int)
    requires
        0 <= i <= j < ranks.len(),
        forall|at: int| 0 <= at && at + 1 < ranks.len() ==> no_later(#[trigger] ranks[at], ranks[at + 1]),
    ensures no_later(ranks[i], ranks[j]), ranks[i].0 <= ranks[j].0,
    decreases j - i,
{
    one_order(ranks[i], ranks[i], ranks[i]);
    if i < j {
        neighbours_order_a_page(ranks, i, j - 1);
        assert(no_later(ranks[j - 1], ranks[j - 1 + 1]));
        one_order(ranks[i], ranks[j - 1], ranks[j]);
    }
}

}
