//! Where a walk of the databases with a fire starts, how much it reads at once, and where a page with a withheld due ends.
//!
//! `verification/verus/w25_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many entries are read next: what the page may still examine, and at most one listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= listing,
    examined <= scan ==> out <= scan - examined,
    examined >= scan ==> out == 0,
    examined < scan && listing > 0 ==> out > 0,
    out < listing && examined <= scan ==> out == scan - examined,
))]
pub(super) fn entries_wanted(scan: usize, examined: usize, listing: usize) -> usize {
    if examined >= scan {
        0
    } else if scan - examined < listing {
        scan - examined
    } else {
        listing
    }
}

/// The databases that a walk reads next: the one that its position stands in, or those of a listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> timer is Some,
    out matches Some(stand) ==> stand.0 == db && timer == Some(stand.1),
))]
pub(super) fn stands_within<D, T>(db: D, timer: Option<T>) -> Option<(D, T)> {
    match timer {
        Some(timer) => Some((db, timer)),
        None => None,
    }
}

/// Whether a walk ends after a listing: no name is left behind the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !more))]
pub(super) fn walk_ends(more: bool) -> bool {
    !more
}

/// The first listed database that the page does not tell of. `told` has one answer for each, in page order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> forall|i: int| 0 <= i < told@.len() ==> #[trigger] told@[i],
    out matches Some(at) ==> at < told@.len() && !told@[at as int]
        && forall|i: int| 0 <= i < at ==> #[trigger] told@[i],
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn first_untold(told: &[bool]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= told@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] told@[i],
        decreases told@.len() - at,
    ))]
    while at < told.len() {
        if !told[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!told@[at as int]); }
            return Some(at);
        }
        at += 1;
    }
    None
}

/// Where the next page reads a withheld database: from its first due, or behind the due that did not stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if from_first { first } else { behind }))]
pub(super) fn resumes_at<P>(from_first: bool, first: P, behind: P) -> P {
    if from_first { first } else { behind }
}

/// Whether a page that ends before the database `withheld` keeps a due of `db`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> db < withheld))]
pub(super) fn page_keeps(db: u128, withheld: u128) -> bool {
    db < withheld
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_walk_reads_no_more_than_the_page_may_examine() {
        assert_eq!([0, 900, 1000, 1024, 1025].map(|examined| entries_wanted(1024, examined, 128)), [128, 124, 24, 0, 0]);
        assert_eq!((first_untold(&[]), first_untold(&[true]), first_untold(&[true, false, false])), (None, None, Some(1)));
    }
}

/// A page resumes behind the last examined timer, including when its share is spent exactly.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if examined >= limit { Some(timer) } else { None },
))]
pub(super) fn stopped_at<T>(examined: usize, limit: usize, timer: T) -> Option<T> {
    if examined < limit { None } else { Some(timer) }
}
