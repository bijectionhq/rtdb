// A read of one row by its envelopes finds the versions that a look at each version finds.
use crate::envelope::{enveloped, none_meets};
use crate::window_step::{holds, meets};
use vstd::prelude::*;

verus! {

/// ROW-ENVELOPES-1: a row without a version starts the envelopes, which `appended` then keeps for every row.
proof fn a_row_starts_enveloped()
    ensures enveloped(Seq::<(i64, i64)>::empty(), Seq::<(i64, i64)>::empty()),
{
}

/// ROW-ENVELOPES-2: a walk that goes on below each version it found passes none that meets the window: between two answers
/// of `newest_meeting` the only one is the first.
proof fn a_walk_passes_no_version(spans: Seq<(i64, i64)>, below: int, found: int, next: int, lo: int, hi: int)
    requires
        0 <= next < found < below <= spans.len(),
        none_meets(spans, found + 1, below, lo, hi),
        none_meets(spans, next + 1, found, lo, hi),
    ensures forall|i: int| next < i < below && meets(#[trigger] spans[i], lo, hi) ==> i == found,
{
}

/// ROW-ENVELOPES-3: the newest version that meets the one instant `at` is the one a read at `at` shows: it holds the
/// instant, and no newer one does.
proof fn the_newest_at_an_instant(spans: Seq<(i64, i64)>, found: int, at: int)
    requires
        0 <= found < spans.len(),
        meets(spans[found], at, at + 1),
        none_meets(spans, found + 1, spans.len() as int, at, at + 1),
    ensures
        holds(spans[found], at),
        forall|i: int| found < i < spans.len() ==> !holds(#[trigger] spans[i], at),
{
    assert forall|i: int| found < i < spans.len() implies !holds(#[trigger] spans[i], at) by {
        assert(!meets(spans[i], at, at + 1));
    }
}

}
