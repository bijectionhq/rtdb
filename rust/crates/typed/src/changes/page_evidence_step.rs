//! What the evidence of a feed event has to agree on before a page discloses it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a feed says with a put of the images that it replaces.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Claim {
    /// The feed does not say.
    Unstated,
    /// The put shows no image, since it replaced none or put the same row again.
    Fresh,
    /// The put shows each image that it replaced.
    Shown,
    /// At least one image is not shown.
    Withheld,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn agreed(claim: Claim, put: bool, before: usize) -> bool {
    match claim {
        Claim::Unstated => true,
        Claim::Fresh => put && before == 0,
        Claim::Shown => put && before > 0,
        Claim::Withheld => put,
    }
}

pub(super) open spec fn counted(partial: bool, put: bool, delete: bool, matched: u32, before: usize) -> bool {
    !partial && before <= 1 && matched == before && (put || (delete && before == 1))
}
}

/// Only an event that is no erase may leave the row out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (erased ==> id > 0),
))]
#[inline]
pub(super) fn erase_names_row(erased: bool, id: usize) -> bool {
    !erased || id > 0
}

/// A series edit without a sample has no units to disclose.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (units is None || units == Some(0usize)),
))]
#[inline]
pub(super) fn unlabelled(units: Option<usize>) -> bool {
    match units {
        Some(count) => count == 0,
        None => true,
    }
}

/// The edit of a series repeats the address of its event and discloses no unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (place && table && series && (units is None || units == Some(0usize))),
))]
#[inline]
pub(super) fn series_agrees(place: bool, table: bool, series: bool, units: Option<usize>) -> bool {
    place && table && series && unlabelled(units)
}

/// Each image repeats the address of its event and discloses no unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (place && id && units == 0),
))]
#[inline]
pub(super) fn image_agrees(place: bool, id: bool, units: usize) -> bool {
    place && id && units == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put && before == 0),
))]
#[inline]
pub(super) fn shows_none(put: bool, before: usize) -> bool {
    put && before == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put && before > 0),
))]
#[inline]
pub(super) fn shows_some(put: bool, before: usize) -> bool {
    put && before != 0
}

/// Whether the claim fits the action and the images beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agreed(claim, put, before),
))]
#[inline]
pub(super) fn claim_agrees(claim: Claim, put: bool, before: usize) -> bool {
    match claim {
        Claim::Unstated => true,
        Claim::Fresh => shows_none(put, before),
        Claim::Shown => shows_some(put, before),
        Claim::Withheld => put,
    }
}

/// A put or a delete of one image has a transition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put || (delete && before == 1)),
))]
#[inline]
pub(super) fn has_transition(put: bool, delete: bool, before: usize) -> bool {
    put || (delete && before == 1)
}

/// The transition counts each image that the event shows, of which there is at most one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before <= 1 && matched == before),
))]
#[inline]
pub(super) fn counts_images(matched: u32, before: usize) -> bool {
    before <= 1 && matched as usize == before
}

/// An event without a transition claims nothing. A partly shown commit can prove none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match matched {
        Some(count) => counted(partial, put, delete, count, before),
        None => true,
    },
))]
#[inline]
pub(super) fn transition_agrees(matched: Option<u32>, partial: bool, put: bool, delete: bool, before: usize) -> bool {
    match matched {
        Some(count) => !partial && has_transition(put, delete, before) && counts_images(count, before),
        None => true,
    }
}
