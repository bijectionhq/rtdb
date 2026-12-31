//! Where a search between two keys begins and ends, and what a set says of an item that is put in.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::ops::Bound;
#[cfg(verus_keep_ghost)]
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::PartialOrdSpec};

/// One end of a search.
#[derive(Clone, Copy)]
pub(super) enum Edge<K> {
    /// Every key on this side.
    Open,
    /// The keys past the bound.
    Past(K),
    /// The bound itself as well.
    Upto(K),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a search with the lower end `edge` finds a key. `above` says that it lies above the bound, and `at` that it is the bound.
pub(super) open spec fn starts_before<K>(edge: Edge<K>, above: bool, at: bool) -> bool {
    match edge { Edge::Open => true, Edge::Past(_) => above, Edge::Upto(_) => above || at }
}

/// Whether a search with the upper end `edge` finds a key. `below` says that it lies below the bound, and `at` that it is the bound.
pub(super) open spec fn ends_after<K>(edge: Edge<K>, below: bool, at: bool) -> bool {
    match edge { Edge::Open => true, Edge::Past(_) => below, Edge::Upto(_) => below || at }
}

/// A persistent set returns the old item on either kind of edit.
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.displacement
pub(crate) open spec fn displacement_changed<T>(old_item: Option<T>, removing: bool) -> bool {
    match old_item { Some(_) => removing, None => !removing }
}

}

/// Whether a key can lie above one bound and at or below the other. `crossed` says that the first is not below the second, and is
/// `None` where a side is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (crossed != Some(true)),
))]
// lean-link: erase_acknowledgement = RTDB.Erase.Inflight.inRange
pub(super) fn leaves_room(crossed: Option<bool>) -> bool {
    match crossed {
        Some(crossed) => !crossed,
        None => true,
    }
}

/// The lower end of a search. The bound itself is not found.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match given { Some(key) => Edge::Past(key), None => Edge::Open },
        forall|above: bool, at: bool| #[trigger] starts_before(out, above, at) <==> (given is Some ==> above),
))]
pub(super) fn lower_edge<K>(given: Option<K>) -> Edge<K> {
    match given {
        Some(after) => Edge::Past(after),
        None => Edge::Open,
    }
}

/// The upper end of a search. The bound itself is found.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match given { Some(key) => Edge::Upto(key), None => Edge::Open },
        forall|below: bool, at: bool| #[trigger] ends_after(out, below, at) <==> (given is Some ==> below || at),
))]
pub(super) fn upper_edge<K>(given: Option<K>) -> Edge<K> {
    match given {
        Some(through) => Edge::Upto(through),
        None => Edge::Open,
    }
}

/// No search for coincident or crossed cuts. An absent cut leaves that side unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        after is None || through is None ==> out is Some,
        out matches Some((lower, upper)) ==> {
            &&& lower == match after { Some(k) => Edge::Past(k), None => Edge::Open }
            &&& upper == match through { Some(k) => Edge::Upto(k), None => Edge::Open }
        },
        K::obeys_partial_cmp_spec() ==> match (after, through) {
            (Some(lo), Some(hi)) => (out is None) == (
                lo.partial_cmp_spec(hi) == Some(Ordering::Equal) || lo.partial_cmp_spec(hi) == Some(Ordering::Greater)
            ),
            _ => out is Some,
        },
))]
pub(super) fn search_edges<'k, K: Ord>(after: Option<&'k K>, through: Option<&'k K>) -> Option<(Edge<&'k K>, Edge<&'k K>)> {
    let crossed = match (after, through) {
        (Some(lo), Some(hi)) => Some(PartialOrd::ge(lo, hi)),
        _ => None,
    };
    if !leaves_room(crossed) { return None; }
    Some((lower_edge(after), upper_edge(through)))
}

/// The two bounds, or None where no key can lie between them: a standard map stops the program there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    after is None || through is None ==> out is Some,
    out matches Some((lower, upper)) ==> {
        &&& lower == match after { Some(lo) => Bound::Excluded(lo), None => Bound::Unbounded }
        &&& upper == match through { Some(hi) => Bound::Included(hi), None => Bound::Unbounded }
    },
    K::obeys_partial_cmp_spec() ==> match (after, through) {
        (Some(lo), Some(hi)) => (out is None) == (
            lo.partial_cmp_spec(hi) == Some(std::cmp::Ordering::Equal)
                || lo.partial_cmp_spec(hi) == Some(std::cmp::Ordering::Greater)
        ),
        _ => out is Some,
    },
))]
pub(super) fn bounds<'k, K: Ord>(after: Option<&'k K>, through: Option<&'k K>) -> Option<(Bound<&'k K>, Bound<&'k K>)> {
    let (lower, upper) = search_edges(after, through)?;
    Some((bound(lower), bound(upper)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match edge {
        Edge::Past(lo) => Bound::Excluded(lo),
        Edge::Upto(hi) => Bound::Included(hi),
        Edge::Open => Bound::Unbounded,
    },
))]
fn bound<K>(edge: Edge<K>) -> Bound<K> {
    match edge {
        Edge::Past(key) => Bound::Excluded(key),
        Edge::Upto(key) => Bound::Included(key),
        Edge::Open => Bound::Unbounded,
    }
}

/// Insertion changes membership exactly when it displaced no item.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> replaced is None,
    out == displacement_changed(replaced, false),
))]
pub(crate) fn is_new<T>(replaced: Option<T>) -> bool {
    replaced.is_none()
}

/// Removal changes membership exactly when it returned an item.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> removed is Some,
    out == displacement_changed(removed, true),
))]
pub(crate) fn was_present<T>(removed: Option<T>) -> bool {
    removed.is_some()
}
