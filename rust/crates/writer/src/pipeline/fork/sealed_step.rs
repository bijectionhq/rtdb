//! What a boundary root without a writer rests on: the published root that already is the boundary, and the erases that it must be masked under.
//!
//! `verification/verus/sealed_boundary` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a published root lies against the sealed end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PublishedEnd {
    /// Below the end: the boundary is still to be derived.
    Older,
    /// At exactly the end: this root is the boundary.
    Boundary,
    /// Above the end: another writer went on, so no boundary is derived.
    Newer,
}

/// Where a root published through `through` lies against the sealed `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Older <==> through < end,
        out is Boundary <==> through == end,
        out is Newer <==> through > end,
))]
pub(super) fn published_end(through: u64, end: u64) -> PublishedEnd {
    if through < end {
        PublishedEnd::Older
    } else if through > end {
        PublishedEnd::Newer
    } else {
        PublishedEnd::Boundary
    }
}

/// Whether masks read at `marked` cover the erase committed at `owed`. Without a mark no erase of this database is covered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        marked is None ==> !out,
        marked is Some ==> out == (owed <= marked->0),
))]
pub(super) fn masked_through(owed: u64, marked: Option<u64>) -> bool {
    match marked {
        Some(marked) => owed <= marked,
        None => false,
    }
}
