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

/// A reader skips exactly the open interval between the requested cut and the marker.
fn a_rewind_skips_exactly_the_ordered_interval(cut: u64, head: u64, marker: u64, position: u64)
    requires cut < head,
{
    let told = ordered(cut, head, true);
    assert(told == RestoreOrder::Rewind(cut));
    if marker <= head { return; }
    if let RestoreOrder::Rewind(cap) = told {
        let span = UndoneSpan { cap, marker };
        let valid = span.valid();
        let undone = span.contains(position);
        let next = span.advance(position);
        assert(valid);
        assert(undone <==> cut < position < marker);
        assert(next == if cut < position < marker { marker } else { position });
    }
}

/// Both routes leave a head unchanged exactly when the cut reaches it.
pub(crate) fn an_order_without_a_marker_reaches_the_head(cut: u64, head: u64, rooted: bool)
{
    let told = ordered(cut, head, rooted);
    assert(told is Nothing <==> cut >= head);
    assert(told is Unrooted <==> cut < head && !rooted);
}

}
