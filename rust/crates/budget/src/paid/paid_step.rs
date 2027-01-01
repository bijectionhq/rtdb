//! When a container has to pay for more room, how much it asks for, and what is left of a refused move.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a move that asked for `asked` places is tried again for the `needed` ones.
pub(super) open spec fn tried_again(refused: bool, asked: int, needed: int) -> bool {
    refused && asked > needed
}

/// The places that are paid for after a move.
pub(super) open spec fn places_after(moved: bool, asked: int, old: int) -> int {
    if !moved { old } else { asked }
}
}

/// What becomes of an entry that a set is offered.
#[derive(Clone, Copy)]
pub(super) enum Offer {
    /// It is there already.
    Present,
    /// It needs no further place: one is paid for, whether or not the entry is new.
    Paid,
    /// It needs a place that nobody pays for yet.
    Claims,
}

/// What a vector asks for before more entries come.
#[derive(Clone, Copy)]
pub(super) enum Wants {
    /// The paid places are enough.
    Nothing,
    /// Places for this many entries in all.
    Room(usize),
    /// No count holds the entries.
    TooMany,
}

/// Whether each paid place has an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == paid,
))]
pub(super) fn is_full(held: usize, paid: usize) -> bool {
    held == paid
}

/// The entries that there are once `more` came. `None` where no count holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> held + more <= usize::MAX,
        out matches Some(all) ==> all == held + more,
))]
pub(super) fn with_more(held: usize, more: usize) -> Option<usize> {
    if more > usize::MAX - held { None } else { Some(held + more) }
}

/// Whether `count` entries are more than the places that are paid for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > paid,
))]
pub(super) fn exceeds(count: usize, paid: usize) -> bool {
    count > paid
}

/// How many entries are missing up to `count`. `None` where there are more already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> held > count,
        out matches Some(more) ==> held + more == count,
))]
pub(super) fn missing(count: usize, held: usize) -> Option<usize> {
    if held > count { None } else { Some(count - held) }
}

/// What a vector with `held` entries in `paid` places asks for before `more` come.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> held + more <= paid,
        out is TooMany <==> held + more > usize::MAX,
        out matches Wants::Room(needed) ==> needed == held + more && needed > paid,
))]
pub(super) fn wants(held: usize, more: usize, paid: usize) -> Wants {
    if more > usize::MAX - held {
        Wants::TooMany
    } else if held + more <= paid {
        Wants::Nothing
    } else {
        Wants::Room(held + more)
    }
}

/// What a refused move asks for the second time: just what the entries need, where that is less than it asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> tried_again(refused, asked as int, needed as int),
        out matches Some(again) ==> again == needed,
))]
pub(super) fn retry_size(refused: bool, asked: usize, needed: usize) -> Option<usize> {
    if refused && asked > needed { Some(needed) } else { None }
}

/// The places that a vector goes on paying for after a move: the new ones, or the `old` ones where the buffer never came.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == places_after(moved, asked as int, old as int),
))]
pub(super) fn kept_places(moved: bool, asked: usize, old: usize) -> usize {
    if moved { asked } else { old }
}

/// How many places a buffer needs beyond the entries that it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held <= places ==> held + out == places,
        held > places ==> out == 0,
))]
pub(super) fn beyond(places: usize, held: usize) -> usize {
    if held <= places { places - held } else { 0 }
}

/// The fewest places that a full membership set claims. It covers what is needed, and at least
/// the `first` entries that its caller expects.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= needed, out >= first, out == needed || out == first,
))]
pub(super) fn first_claim(needed: usize, first: usize) -> usize {
    if needed >= first { needed } else { first }
}

/// What becomes of an offered entry. Only a full set has to know whether the entry is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Paid <==> !full,
        out is Present <==> (full && present),
        out is Claims <==> (full && !present),
))]
pub(super) fn offer(full: bool, present: bool) -> Offer {
    if !full {
        Offer::Paid
    } else if present {
        Offer::Present
    } else {
        Offer::Claims
    }
}
