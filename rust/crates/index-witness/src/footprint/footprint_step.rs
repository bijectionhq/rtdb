//! When a commit makes the answer of a read stale, and which candidate ranges become one. Verus area `w21_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a statistic is after one more sum. A sum that does not fit leaves it.
pub open spec fn next_total(held: i128, sum: Option<i128>) -> i128 {
    match sum { Some(total) => total, None => held }
}

pub open spec fn all_fit(so_far: bool, sum: Option<i128>) -> bool { so_far && sum is Some }

pub open spec fn stale(met: bool, drifted: bool, fits: bool) -> bool { met || drifted || !fits }

}

/// Each frequency axis has its own term.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> terms == frequencies,
))]
pub(crate) fn axes_agree(terms: usize, frequencies: usize) -> bool {
    terms == frequencies
}

/// Two neighbours are joined only inside one place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (placed && same_place),
))]
pub(crate) fn joins_in_place(placed: bool, same_place: bool) -> bool {
    placed && same_place
}

/// Whether a round of joins changed the candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> joined != held,
))]
pub(crate) fn joined_any(held: usize, joined: usize) -> bool {
    joined != held
}

/// The place that stands for a range: only one that holds all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if encloses { Some(place) } else { None },
))]
pub(crate) fn holding_place<P>(encloses: bool, place: P) -> Option<P> {
    if encloses { Some(place) } else { None }
}

/// A statistic after the entries of one commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == next_total(held, sum),
))]
pub(crate) fn tallied(held: i128, sum: Option<i128>) -> i128 {
    match sum {
        Some(total) => total,
        None => held,
    }
}

/// Whether every sum up to this one fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == all_fit(so_far, sum),
))]
pub(crate) fn still_fits(so_far: bool, sum: Option<i128>) -> bool {
    so_far && sum.is_some()
}

/// Whether live statistics left the band in which the answer stands. A read without statistics has no band.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> within == Some(false),
))]
pub(crate) fn left_band(within: Option<bool>) -> bool {
    match within {
        Some(inside) => !inside,
        None => false,
    }
}

/// Whether the read is evaluated again: a candidate was written, its statistics drifted, or a sum says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stale(met, drifted, fits),
))]
pub(crate) fn rechecks(met: bool, drifted: bool, fits: bool) -> bool {
    met || drifted || !fits
}
