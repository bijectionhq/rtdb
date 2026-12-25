//! What a maintained ranked window does with one entry, and when it may answer.
//!
//! The window keeps every entry of its source that ranks before its cutoff. Without a cutoff it keeps them all. The
//! source is what a fresh read ranks, and the window never reads it. [`place`] decides from three comparisons, and
//! `Window::offer` in `window.rs` carries the decision out. Bijection's Lean `Laws/Read/RankedWindow.lean` states the same
//! steps as `Move`: `Pass` is `pass`, `Admit` is `admit`, `Bound` is `tighten` and `pass`, and `Evict` is `tighten` and
//! `admit`. [`certified`] is its `certified`.
//!
//! The Verus area is `ranked_window`. The laws hold for every strict weak order of the entries: two entries can
//! tie, as 1.5 and 1.50 do, and then the source and the window hold both or neither.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where an offered entry goes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// The entries have one order. An entry that ranks before another ranks before or after each third one accordingly.
pub open spec fn weak<A>(order: spec_fn(A, A) -> bool) -> bool {
    &&& forall|a: A| !#[trigger] order(a, a)
    &&& forall|a: A, b: A, c: A| #[trigger] order(a, b) && #[trigger] order(b, c) ==> order(a, c)
    &&& forall|a: A, b: A, c: A| #[trigger] order(a, c) ==> #[trigger] order(a, b) || order(b, c)
}

/// Neither entry ranks before the other, so they are one entry in two forms.
pub open spec fn ties<A>(order: spec_fn(A, A) -> bool, a: A, b: A) -> bool { !order(a, b) && !order(b, a) }

/// The entries hold every form of each.
pub open spec fn closed<A>(order: spec_fn(A, A) -> bool, entries: spec_fn(A) -> bool) -> bool {
    forall|a: A, b: A| #[trigger] entries(a) && #[trigger] ties(order, a, b) ==> entries(b)
}

/// The entries that a window keeps, their number, and its cutoff.
#[verifier::reject_recursive_types(A)]
pub ghost struct Seen<A> {
    pub kept: spec_fn(A) -> bool,
    pub count: int,
    pub cut: Option<A>,
}

pub open spec fn before<A>(order: spec_fn(A, A) -> bool, cut: Option<A>, rank: A) -> bool {
    match cut { Some(bound) => order(rank, bound), None => true }
}

/// The window keeps exactly the entries of the source that rank before its cutoff.
pub open spec fn holds<A>(order: spec_fn(A, A) -> bool, window: Seen<A>, source: spec_fn(A) -> bool) -> bool {
    forall|rank: A| #[trigger] (window.kept)(rank) == (source(rank) && before(order, window.cut, rank))
}

/// The source with one entry more.
pub open spec fn grown<A>(order: spec_fn(A, A) -> bool, source: spec_fn(A) -> bool, new: A) -> spec_fn(A) -> bool {
    |rank: A| ties(order, rank, new) || source(rank)
}

/// One entry offered to a window of at most `capacity` entries. `last` is its last entry when it is full.
#[verifier::reject_recursive_types(A)]
pub ghost struct Offer<A> {
    pub order: spec_fn(A, A) -> bool,
    pub window: Seen<A>,
    pub source: spec_fn(A) -> bool,
    pub new: A,
    pub last: A,
    pub capacity: int,
}

/// The comparisons are those of the offer.
pub open spec fn compares<A>(offer: Offer<A>, below: bool, full: bool, before_last: bool) -> bool {
    &&& weak(offer.order)
    &&& closed(offer.order, offer.source)
    &&& holds(offer.order, offer.window, offer.source)
    &&& !(offer.source)(offer.new)
    &&& offer.window.count <= offer.capacity
    &&& below == before(offer.order, offer.window.cut, offer.new)
    &&& full == (offer.window.count >= offer.capacity)
    &&& full ==> (offer.window.kept)(offer.last) && before_last == (offer.order)(offer.new, offer.last)
        && forall|rank: A| #[trigger] (offer.window.kept)(rank) ==> ties(offer.order, rank, offer.last) || (offer.order)(rank, offer.last)
}

/// The window after the offer.
pub open spec fn placed<A>(offer: Offer<A>, place: Place) -> Seen<A> {
    let was = offer.window;
    match place {
        Place::Pass => was,
        Place::Admit => Seen { kept: |rank: A| ties(offer.order, rank, offer.new) || (was.kept)(rank), count: was.count + 1, cut: was.cut },
        Place::Bound => Seen { kept: was.kept, count: was.count, cut: Some(offer.new) },
        Place::Evict => Seen {
            kept: |rank: A| ties(offer.order, rank, offer.new) || !ties(offer.order, rank, offer.last) && (was.kept)(rank),
            count: was.count,
            cut: Some(offer.last),
        },
    }
}

/// `complete` and `kept` are those of the window.
pub open spec fn counted<A>(order: spec_fn(A, A) -> bool, window: Seen<A>, source: spec_fn(A) -> bool, complete: bool, kept: usize) -> bool {
    weak(order) && holds(order, window, source) && complete == (window.cut is None) && window.count == kept
}

/// Every entry of the source that the window does not keep ranks after more than `limit` entries that it keeps. So the
/// first `limit` entries of the two are the same, and more remain in the one where more remain in the other.
pub open spec fn answers<A>(order: spec_fn(A, A) -> bool, window: Seen<A>, source: spec_fn(A) -> bool, limit: int) -> bool {
    forall|rank: A, held: A| #[trigger] source(rank) && !(window.kept)(rank) && #[trigger] (window.kept)(held)
        ==> window.count > limit && order(held, rank)
}

/// One entry of the source beside the window that [`place`] leaves.
proof fn placed_entry<A>(offer: Offer<A>, below: bool, full: bool, before_last: bool, place: Place, rank: A)
    requires
        compares(offer, below, full, before_last),
        place == if !below { Place::Pass } else if !full { Place::Admit } else if before_last { Place::Evict } else { Place::Bound },
    ensures
        (placed(offer, place).kept)(rank)
            == (grown(offer.order, offer.source, offer.new)(rank) && before(offer.order, placed(offer, place).cut, rank)),
{
    let (order, was, new, last) = (offer.order, offer.window, offer.new, offer.last);
    assert((was.kept)(rank) == ((offer.source)(rank) && before(order, was.cut, rank)));
    if full {
        assert((was.kept)(last) == ((offer.source)(last) && before(order, was.cut, last)));
        if below && !before_last {
            if ties(order, last, new) { assert((offer.source)(new)); }
            assert(order(last, new));
            assert(order(last, rank) || order(rank, new));
        }
        if before_last { assert(order(new, rank) || order(rank, last)); }
        if let Some(bound) = was.cut {
            if order(rank, new) && order(new, bound) { assert(order(rank, bound)); }
            if order(rank, last) && order(last, bound) { assert(order(rank, bound)); }
        }
    }
    if let Some(bound) = was.cut {
        if ties(order, rank, new) {
            if order(rank, bound) { assert(order(rank, new) || order(new, bound)); }
            if order(new, bound) { assert(order(new, rank) || order(rank, bound)); }
        }
    }
}

}

/// Where an entry goes that is new to the source. `below` says that it ranks before the cutoff, `full` that the window
/// has no room, and `before_last` that it ranks before the last entry of a full window.
///
/// A window that held the entries of the source before its cutoff still does, and it does not outgrow its capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if !below { Place::Pass } else if !full { Place::Admit } else if before_last { Place::Evict } else { Place::Bound }),
))]
pub fn place(below: bool, full: bool, before_last: bool) -> Place {
    if !below { Place::Pass }
    else if !full { Place::Admit }
    else if before_last { Place::Evict }
    else { Place::Bound }
}

/// Whether the window may answer its first `limit` entries. `complete` says that it has no cutoff. The caller reads the
/// source again otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (complete || kept > limit),
))]
pub fn certified(complete: bool, kept: usize, limit: usize) -> bool { complete || kept > limit }

#[cfg(verus_keep_ghost)]
verus! {

/// A source that grows by one entry still holds every form of each.
pub proof fn a_grown_source_is_closed<A>(order: spec_fn(A, A) -> bool, source: spec_fn(A) -> bool, new: A)
    requires weak(order), closed(order, source),
    ensures closed(order, grown(order, source, new)),
{
    let grown = grown(order, source, new);
    assert forall|a: A, b: A| #[trigger] grown(a) && #[trigger] ties(order, a, b) implies grown(b) by {
        if ties(order, a, new) {
            if order(b, new) { assert(order(b, a) || order(a, new)); }
            if order(new, b) { assert(order(new, a) || order(a, b)); }
            assert(ties(order, b, new));
        }
    }
}

/// RANKED-WINDOW-1: an entry that goes where [`place`] says keeps the window, and the window does not outgrow its
/// capacity.
pub proof fn a_placed_entry_keeps_the_window<A>(offer: Offer<A>, below: bool, full: bool, before_last: bool, place: Place)
    requires
        compares(offer, below, full, before_last),
        place == if !below { Place::Pass } else if !full { Place::Admit } else if before_last { Place::Evict } else { Place::Bound },
    ensures
        holds(offer.order, placed(offer, place), grown(offer.order, offer.source, offer.new)),
        placed(offer, place).count <= offer.capacity,
{
    let next = placed(offer, place);
    assert forall|rank: A| #[trigger] (next.kept)(rank)
        == (grown(offer.order, offer.source, offer.new)(rank) && before(offer.order, next.cut, rank)) by {
        placed_entry(offer, below, full, before_last, place, rank);
    }
}

/// RANKED-WINDOW-2: a window that [`certified`] admits answers as its source does.
pub proof fn a_certified_window_answers<A>(order: spec_fn(A, A) -> bool, window: Seen<A>, source: spec_fn(A) -> bool, complete: bool, kept: usize, limit: usize)
    requires counted(order, window, source, complete, kept), complete || kept > limit,
    ensures answers(order, window, source, limit as int),
{
    assert forall|rank: A, held: A| #[trigger] source(rank) && !(window.kept)(rank) && #[trigger] (window.kept)(held)
        implies window.count > limit && order(held, rank) by {
        assert((window.kept)(rank) == (source(rank) && before(order, window.cut, rank)));
        assert((window.kept)(held) == (source(held) && before(order, window.cut, held)));
        if let Some(bound) = window.cut {
            if order(held, bound) { assert(order(held, rank) || order(rank, bound)); }
        }
    }
}

}
