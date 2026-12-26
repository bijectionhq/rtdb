//! Which rows of settled erases an opening leaves in the ledger.
//!
//! The marker of a ledger is read first, and only then is it asked whether the root that the database opens from is published.
//! [`RootPastErases`] says of that one root that it holds nothing of the erases through the marker. An answer about another
//! root does not fit, and without an answer nothing is left out. The marker is read once for as long as the database is open:
//! a head in memory can be older than a later settled erase.
//!
//! That the two are read in this order stays with the caller.
//!
//! Verus area `settled_erases`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::roots::{Root, RootPastErases};
#[cfg(verus_keep_ghost)]
use super::roots::same;

#[cfg(verus_keep_ghost)]
verus! {

/// The entry at `position` keeps its rows in the ledger alone.
// lean-link: settled_masks = RTDB.Erase.SettledMasks.omits
pub open spec fn is_left(through: Option<u64>, position: u64) -> bool {
    through matches Some(last) && position <= last
}

// lean-link: settled_masks = RTDB.Erase.SettledMasks.Reusable
pub open spec fn still_serves_spec(read: Option<u64>, now: Option<u64>) -> bool {
    match read {
        None => true,
        Some(boundary) => match now { None => false, Some(limit) => boundary <= limit },
    }
}

// lean-link: settled_masks = RTDB.Erase.SettledMasks.combined
pub open spec fn combined_bound_spec(prior: Option<u64>, suffix: Option<u64>) -> Option<u64> {
    match prior {
        None => suffix,
        Some(previous) => match suffix {
            None => prior,
            Some(next) => if previous <= next { suffix } else { prior },
        },
    }
}

}

/// The last entry whose rows `database` leaves in the ledger while it is open from `opened`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(last) => past matches Some(past) && opened matches Some(root)
            && past.owner() == database@ && same(past.of_root(), root) && last == past.last(),
        None => !(past matches Some(past) && opened matches Some(root)
            && past.owner() == database@ && same(past.of_root(), root)),
    },
))]
pub fn left_through(past: Option<&RootPastErases>, database: &[u8; 16], opened: Option<Root>) -> Option<u64> {
    match (past, opened) {
        (Some(past), Some(root)) => past.through(database, &root),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_left(through, position)))]
pub fn leaves_rows(through: Option<u64>, position: u64) -> bool {
    match through {
        Some(last) => position <= last,
        None => false,
    }
}

/// Whether masks that were read under `read` still serve where `now` counts: they left out no entry that has to be read now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == still_serves_spec(read, now),
        out ==> forall|position: u64| is_left(read, position) ==> is_left(now, position),
        !out ==> exists|position: u64| is_left(read, position) && !is_left(now, position),
))]
pub fn still_serves(read: Option<u64>, now: Option<u64>) -> bool {
    match (read, now) {
        (None, _) => true,
        (Some(read), Some(now)) => {
            #[cfg(verus_keep_ghost)]
            proof! { if read > now { assert(is_left(Some(read), read) && !is_left(Some(now), read)); } }
            read <= now
        }
        (Some(_), None) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(is_left(read, read.unwrap()) && !is_left(now, read.unwrap())); }
            false
        }
    }
}

/// A suffix read can add a restriction to the cached masks, but cannot undo one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == combined_bound_spec(prior, suffix),
    forall|position: u64| #[trigger] is_left(out, position)
        == (is_left(prior, position) || is_left(suffix, position)),
))]
pub(crate) fn combined_bound(prior: Option<u64>, suffix: Option<u64>) -> Option<u64> {
    if still_serves(prior, suffix) { suffix } else { prior }
}
