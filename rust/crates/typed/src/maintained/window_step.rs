//! What a maintained ranked window does with one entry, and when it may answer.
//!
//! The window keeps every entry of its source that ranks before its cutoff. Without a cutoff it keeps them all. The
//! source is what a fresh read ranks, and the window never reads it. [`place`] decides from three comparisons, and
//! `MaintainedTopK::offer` carries the decision out. Bijection's Lean `Laws/Read/RankedWindow.lean` states the same
//! steps as `Move`: `Pass` is `pass`, `Admit` is `admit`, `Bound` is `tighten` and `pass`, and `Evict` is `tighten` and
//! `admit`. [`certified`] is its `certified`.
//!
//! The Verus area is `ranked_window`. A rank is an integer there: only the order of ranks is used, and every finite
//! order embeds in the integers.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where an offered entry goes.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Place {
    /// It ranks at or past the cutoff, so nothing changes.
    Pass,
    /// It enters the window.
    Admit,
    /// The window is full of better entries, so the cutoff falls to the offered one.
    Bound,
    /// The window is full, so the last entry leaves, the cutoff falls to it, and the offered one enters.
    Evict,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The ranks that a window keeps, their number, and its cutoff.
pub ghost struct Window {
    pub kept: Set<int>,
    pub count: int,
    pub cut: Option<int>,
}

pub open spec fn before(cut: Option<int>, rank: int) -> bool {
    match cut { Some(bound) => rank < bound, None => true }
}

/// The window keeps exactly the entries of the source that rank before its cutoff.
pub open spec fn holds(window: Window, source: Set<int>) -> bool {
    forall|rank: int| #[trigger] window.kept.contains(rank) <==> source.contains(rank) && before(window.cut, rank)
}

/// One entry offered to a window of at most `capacity` entries. `last` is its last entry when it is full.
pub ghost struct Offer {
    pub window: Window,
    pub source: Set<int>,
    pub new: int,
    pub last: int,
    pub capacity: int,
}

/// The comparisons are those of the offer.
pub open spec fn compares(offer: Offer, below: bool, full: bool, before_last: bool) -> bool {
    &&& holds(offer.window, offer.source)
    &&& !offer.source.contains(offer.new)
    &&& offer.window.count <= offer.capacity
    &&& below == before(offer.window.cut, offer.new)
    &&& full == (offer.window.count >= offer.capacity)
    &&& full ==> offer.window.kept.contains(offer.last)
        && (forall|rank: int| #[trigger] offer.window.kept.contains(rank) ==> rank <= offer.last)
        && before_last == (offer.new < offer.last)
}

/// The window after the offer.
pub open spec fn placed(offer: Offer, place: Place) -> Window {
    let was = offer.window;
    match place {
        Place::Pass => was,
        Place::Admit => Window { kept: was.kept.insert(offer.new), count: was.count + 1, cut: was.cut },
        Place::Bound => Window { cut: Some(offer.new), ..was },
        Place::Evict => Window { kept: was.kept.remove(offer.last).insert(offer.new), count: was.count, cut: Some(offer.last) },
    }
}

/// `complete` and `kept` are those of the window.
pub open spec fn counted(window: Window, source: Set<int>, complete: bool, kept: usize) -> bool {
    holds(window, source) && complete == (window.cut is None) && window.count == kept
}

/// Every entry of the source that the window does not keep ranks after more than `limit` entries that it keeps. So the
/// first `limit` entries of the two are the same, and more remain in the one where more remain in the other.
pub open spec fn answers(window: Window, source: Set<int>, limit: int) -> bool {
    forall|rank: int, kept: int| source.contains(rank) && !#[trigger] window.kept.contains(rank) && #[trigger] window.kept.contains(kept)
        ==> window.count > limit && kept < rank
}

}

/// Where an entry goes that is new to the source. `below` says that it ranks before the cutoff, `full` that the window
/// has no room, and `before_last` that it ranks before the last entry of a full window.
///
/// A window that held the entries of the source before its cutoff still does, and it does not outgrow its capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|offer: Offer| #[trigger] compares(offer, below, full, before_last)
        ==> holds(placed(offer, out), offer.source.insert(offer.new)) && placed(offer, out).count <= offer.capacity,
))]
pub fn place(below: bool, full: bool, before_last: bool) -> Place {
    let out = if !below { Place::Pass }
        else if !full { Place::Admit }
        else if before_last { Place::Evict }
        else { Place::Bound };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|offer: Offer| #[trigger] compares(offer, below, full, before_last)
            implies holds(placed(offer, out), offer.source.insert(offer.new)) && placed(offer, out).count <= offer.capacity by {
            let next = placed(offer, out);
            let source = offer.source.insert(offer.new);
            assert forall|rank: int| #[trigger] next.kept.contains(rank)
                <==> source.contains(rank) && before(next.cut, rank) by {
                assert(offer.window.kept.contains(rank) <==> offer.source.contains(rank) && before(offer.window.cut, rank));
                if full { assert(offer.window.kept.contains(offer.last)); }
            }
        }
    }
    out
}

/// Whether the window may answer its first `limit` entries. `complete` says that it has no cutoff. The caller reads the
/// source again otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (complete || kept > limit),
        out ==> forall|window: Window, source: Set<int>| #[trigger] counted(window, source, complete, kept)
            ==> answers(window, source, limit as int),
))]
pub fn certified(complete: bool, kept: usize, limit: usize) -> bool {
    let out = complete || kept > limit;
    #[cfg(verus_keep_ghost)]
    proof! {
        if out {
            assert forall|window: Window, source: Set<int>| #[trigger] counted(window, source, complete, kept)
                implies answers(window, source, limit as int) by {
                assert forall|rank: int, held: int| source.contains(rank) && !#[trigger] window.kept.contains(rank)
                    && #[trigger] window.kept.contains(held) implies window.count > limit && held < rank by {
                    assert(before(window.cut, held));
                    assert(!before(window.cut, rank));
                }
            }
        }
    }
    out
}
