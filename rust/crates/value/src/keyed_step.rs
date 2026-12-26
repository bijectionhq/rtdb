//! Where a search between two keys begins and ends, and what a set says of an item that is put in.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One end of a search.
#[derive(Clone, Copy)]
pub(super) enum Edge {
    /// Every key on this side.
    Open,
    /// The keys past the bound.
    Past,
    /// The bound itself as well.
    Upto,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a search with the lower end `edge` finds a key. `above` says that it lies above the bound, and `at` that it is the bound.
pub(super) open spec fn starts_before(edge: Edge, above: bool, at: bool) -> bool {
    match edge { Edge::Open => true, Edge::Past => above, Edge::Upto => above || at }
}

/// Whether a search with the upper end `edge` finds a key. `below` says that it lies below the bound, and `at` that it is the bound.
pub(super) open spec fn ends_after(edge: Edge, below: bool, at: bool) -> bool {
    match edge { Edge::Open => true, Edge::Past => below, Edge::Upto => below || at }
}

}

/// Whether a key can lie above one bound and at or below the other. `crossed` says that the first is not below the second, and is
/// `None` where a side is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> crossed != Some(true),
))]
pub(super) fn leaves_room(crossed: Option<bool>) -> bool {
    match crossed {
        Some(crossed) => !crossed,
        None => true,
    }
}

/// The lower end of a search. The bound itself is not found.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|above: bool, at: bool| #[trigger] starts_before(out, above, at) <==> (given ==> above),
))]
pub(super) fn lower_edge(given: bool) -> Edge {
    if given { Edge::Past } else { Edge::Open }
}

/// The upper end of a search. The bound itself is found.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|below: bool, at: bool| #[trigger] ends_after(out, below, at) <==> (given ==> below || at),
))]
pub(super) fn upper_edge(given: bool) -> Edge {
    if given { Edge::Upto } else { Edge::Open }
}

/// Whether an item is new to a set that gives back the equal one it `replaced`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !replaced,
))]
pub(super) fn is_new(replaced: bool) -> bool {
    !replaced
}
