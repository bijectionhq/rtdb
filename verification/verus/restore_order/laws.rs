// What whoever orders a restore relies on.

use crate::interval::{covers, UndoneSpan};
use crate::order_step::*;
use vstd::prelude::*;

verus! {

/// A marker is appended exactly where the cut lies below the head. It undoes the head, and neither the cut nor a version
/// before it.
pub(crate) fn a_marker_undoes_the_head_and_keeps_the_cut(cut: u64, head: u64, marker: u64)
    requires head < marker,
{
    let told = ordered(cut, head, true);
    if let RestoreOrder::Rewind(cap) = told {
        proof {
            let span = UndoneSpan { cap, marker };
            assert(covers(span, head));
            assert(forall|version: u64| version <= cut ==> !covers(span, version));
        }
    }
    assert(told is Rewind <==> cut < head);
}

/// An order without a marker keeps every version up to the head, unless it is refused.
pub(crate) fn an_order_without_a_marker_reaches_the_head(cut: u64, head: u64, rooted: bool)
{
    let told = ordered(cut, head, rooted);
    assert(told is Nothing ==> cut >= head);
    assert(told is Unrooted ==> cut < head && !rooted);
}

}
