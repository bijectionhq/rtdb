// What a reader of a directory that tiles its object may rely on.

use crate::tiling::{end_of, follows, tiles, tiles_at, Span};
use vstd::prelude::*;

verus! {

/// Two ranges share no byte, and the earlier one lies first.
pub proof fn ranges_are_apart(spans: Seq<Span>, limit: int, i: int, j: int)
    requires tiles(spans, limit), 0 <= i < j < spans.len(),
    ensures spans[i].offset + spans[i].length <= spans[j].offset,
    decreases j,
{
    tiles_at(spans, limit, j);
    assert(spans.take(j).last() == spans[j - 1]);
    if i < j - 1 { ranges_are_apart(spans, limit, i, j - 1); }
}

/// Every byte before the end lies in a range.
pub proof fn every_byte_has_a_range(spans: Seq<Span>, limit: int, at: int) -> (i: int)
    requires tiles(spans, limit), 0 <= at < end_of(spans),
    ensures 0 <= i < spans.len(), spans[i].offset <= at < spans[i].offset + spans[i].length,
    decreases spans.len(),
{
    let last = spans.len() - 1;
    let before = spans.take(last);
    tiles_at(spans, limit, last);
    if spans[last].offset <= at {
        last
    } else {
        assert(tiles(before, limit)) by {
            reveal(tiles);
            assert forall|i: int| 0 <= i < before.len() implies follows(before.take(i), #[trigger] before[i], limit) by {
                assert(before.take(i) =~= spans.take(i));
                assert(before[i] == spans[i]);
            }
        }
        every_byte_has_a_range(before, limit, at)
    }
}

/// A page that a directory leaves for the next one is not taken up again.
pub proof fn pages_only_rise(spans: Seq<Span>, limit: int, i: int, j: int)
    requires tiles(spans, limit), 0 <= i <= j < spans.len(),
    ensures spans[i].page <= spans[j].page,
    decreases j,
{
    if i < j {
        tiles_at(spans, limit, j);
        assert(spans.take(j).last() == spans[j - 1]);
        pages_only_rise(spans, limit, i, j - 1);
    }
}

}
