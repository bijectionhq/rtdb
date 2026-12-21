//! Lookup on the two projected slices supplied to the checkpoint
//! validator. The same calls to UndoneSpan::newest drive retry delivery.

use crate::chain::Named;
use crate::interval::{UndoneSpan, clear, covers, wins};
use vstd::prelude::*;

verus! {

pub(super) open spec fn spans(rows: Seq<Named>) -> Seq<UndoneSpan> {
    rows.map_values(|link: Named| UndoneSpan { cap: link.1.cap.0, marker: link.1.marker.0 })
}

fn local(links: &[Named], position: u64) -> (out: Option<&Named>)
    ensures
        out is None <==> clear(spans(links@), position, 0),
        forall|i: int| #[trigger] wins(spans(links@), position, i) ==> out == Some(&links@[i]),
{
    let project = |link: &Named| -> (span: UndoneSpan)
        ensures span == (UndoneSpan { cap: link.1.cap.0, marker: link.1.marker.0 }),
    {
        link.1.span()
    };
    UndoneSpan::newest(links, position, project, Ghost(spans(links@)))
}

/// An arbitrary eviction boundary. Neither selection nor the reported
/// cap time can observe where full records gave way to compact links.
pub(super) fn split<'a>(
    evicted: &'a [Named], kept: &'a [Named], position: u64,
) -> (out: Option<&'a Named>)
    ensures
        out is None <==> clear(spans(evicted@ + kept@), position, 0),
        forall|i: int| #[trigger] wins(spans(evicted@ + kept@), position, i)
            ==> out == Some(&(evicted@ + kept@)[i]),
{
    let ghost a = spans(evicted@);
    let ghost b = spans(kept@);
    let ghost full = spans(evicted@ + kept@);
    assert(full =~= a + b);
    assert(clear(full, position, 0) <==> clear(a, position, 0) && clear(b, position, 0)) by {
        if clear(full, position, 0) {
            assert forall|i: int| 0 <= i < a.len() implies !covers(#[trigger] a[i], position) by {
                assert(full[i] == a[i]);
            }
            assert forall|i: int| 0 <= i < b.len() implies !covers(#[trigger] b[i], position) by {
                assert(full[a.len() + i] == b[i]);
            }
        } else {
            let i = choose|i: int| 0 <= i < full.len() && covers(#[trigger] full[i], position);
            if i < a.len() {
                assert(full[i] == a[i]);
            } else {
                assert(full[i] == b[i - a.len()]);
            }
        }
    }
    let recent = local(kept, position);
    let winner = match recent {
        Some(_) => recent,
        None => local(evicted, position),
    };
    assert forall|i: int| #[trigger] wins(full, position, i)
        implies winner == Some(&(evicted@ + kept@)[i]) by {
        if i < a.len() {
            assert(full[i] == a[i]);
            assert forall|j: int| i < j < a.len() implies !covers(#[trigger] a[j], position) by {
                assert(full[j] == a[j]);
            }
            assert forall|j: int| 0 <= j < b.len() implies !covers(#[trigger] b[j], position) by {
                assert(full[a.len() + j] == b[j]);
            }
            assert(wins(a, position, i));
        } else {
            let j = i - a.len();
            assert(b[j] == full[i]);
            assert forall|k: int| j < k < b.len() implies !covers(#[trigger] b[k], position) by {
                assert(full[a.len() + k] == b[k]);
            }
            assert(wins(b, position, j));
        }
    }
    winner
}

/// Descendant inheritance adds occupancy masks but cannot conceal any
/// decision recorded above every inherited marker.
pub(super) fn masked(
    evicted: &[Named], kept: &[Named], inherited: &[UndoneSpan], position: u64,
) -> (out: bool)
    ensures
        out == (!clear(spans(evicted@ + kept@), position, 0) || !clear(inherited@, position, 0)),
        (forall|i: int| 0 <= i < inherited@.len() ==> (#[trigger] inherited@[i]).marker <= position)
            ==> out == !clear(spans(evicted@ + kept@), position, 0),
{
    let project = |span: &UndoneSpan| -> (out: UndoneSpan)
        ensures out == *span,
    {
        *span
    };
    split(evicted, kept, position).is_some()
        || UndoneSpan::newest(inherited, position, project, Ghost(inherited@)).is_some()
}

}
