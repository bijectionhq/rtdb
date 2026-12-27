//! When a listing of the page sweep ends, what follows it, and how much of it one beat deletes.
//!
//! `verification/verus/w35_c02_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a round does once its listing ended for this beat.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum AfterListing {
    /// The whole listing holds nothing to delete, so the next one waits.
    Rest,
    /// Nothing was found so far, and the listing goes on.
    Continue,
    /// What was found waits for its readers and is deleted then.
    Delete,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn full(found: usize, round: usize) -> bool { found >= round }

pub(crate) open spec fn followed(found: usize, continues: bool) -> AfterListing {
    if found > 0 { AfterListing::Delete } else if continues { AfterListing::Continue } else { AfterListing::Rest }
}

/// How many of the listed objects the next beats keep.
pub open spec fn left(listed: usize, most: usize) -> usize {
    if listed > most { (listed - most) as usize } else { 0 }
}

}

/// Whether a round found as many objects as it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> full(found, round)))]
pub(crate) fn is_full(found: usize, round: usize) -> bool {
    round <= found
}

/// What follows a listing that `found` so many objects and `continues` or ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == followed(found, continues)))]
pub(crate) fn after_listing(found: usize, continues: bool) -> AfterListing {
    if found != 0 {
        AfterListing::Delete
    } else if continues {
        AfterListing::Continue
    } else {
        AfterListing::Rest
    }
}

/// The index of the first listed object that this beat deletes. It deletes at most so many, from the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == left(listed, most),
    out <= listed,
    listed - out <= most,
))]
pub(crate) fn delete_from(listed: usize, most: usize) -> usize {
    if listed > most { listed - most } else { 0 }
}
