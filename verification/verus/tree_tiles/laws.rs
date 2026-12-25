//! Every leaf of the tree is in one subtree of a tiling.

use crate::{apart::Leaves, tiles::{joined, tiles, whole, within}};
use vstd::prelude::*;

verus! {

/// The subtree that has `leaf`.
proof fn holder(spans: Seq<Leaves>, n: int, end: u64, leaf: u64) -> (at: int)
    requires
        0 <= n <= spans.len(),
        joined(spans, n, end),
        leaf < end,
    ensures
        0 <= at < n,
        within(spans[at], leaf),
    decreases n,
{
    if leaf >= spans[n - 1].start {
        n - 1
    } else {
        assert(spans[n - 2].end == spans[n - 1].start);
        holder(spans, n - 1, spans[n - 1].start, leaf)
    }
}

/// A later subtree begins after an earlier one ends.
proof fn in_order(spans: Seq<Leaves>, n: int, end: u64, i: int, j: int)
    requires
        0 <= i < j < n <= spans.len(),
        joined(spans, n, end),
    ensures
        spans[i].end <= spans[j].start,
    decreases j - i,
{
    assert(spans[j - 1].end == spans[j].start);
    if i < j - 1 {
        in_order(spans, n, end, i, j - 1);
        assert(spans[j - 1].start < spans[j - 1].end);
    }
}

/// `named` says of each subtree whether it is a named object's. The others are punctured. So every leaf outside the named
/// objects is punctured, and no leaf inside one is.
fn a_leaf_is_named_or_punctured(spans: &[Leaves], leaf: u64, Ghost(named): Ghost<Seq<bool>>)
    requires
        named.len() == spans@.len(),
        leaf < whole(),
{
    if tiles(spans) {
        proof {
            let n = spans@.len() as int;
            let at = holder(spans@, n, whole(), leaf);
            assert(within(spans@[at], leaf));
            assert forall|other: int| 0 <= other < n && named[other] != named[at] implies !within(spans@[other], leaf) by {
                if other < at { in_order(spans@, n, whole(), other, at); }
                if at < other { in_order(spans@, n, whole(), at, other); }
            }
        }
    }
}

}
