//! What a boundary root without a writer rests on: the records of the sealed segment that its opening image leaves unread, the
//! published root that already is the boundary, and the erases that it must be masked under.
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

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the opening image, a root with its last erase, covers records of the segment that starts at `base`.
pub open spec fn covers_some(base: u64, image: Option<(u64, u64)>) -> bool {
    image matches Some(root) && base <= root.0
}

/// Whether the image lies in the prefix sealed at `end`, with its last erase below its own end.
pub open spec fn in_prefix(image: (u64, u64), end: u64) -> bool {
    image.1 <= image.0 && image.0 <= end && image.0 < u64::MAX
}

} // verus!

/// The last erase known where the scan of a sealed segment starts, and the first record that it must read. The records start at
/// `base` over `masking_base`, and `image` is the root that the reader opened, with its last erase. `None` where that root
/// covers records and does not lie in the prefix sealed at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> covers_some(base, image) && !in_prefix(image->0, end),
        !covers_some(base, image) ==> out == Some((masking_base, base)),
        out matches Some(start) ==> covers_some(base, image) ==> {
            &&& start.1 == image->Some_0.0 + 1
            &&& masking_base <= start.0
            &&& image->Some_0.1 <= start.0
            &&& start.0 == masking_base || start.0 == image->Some_0.1
        },
))]
pub(super) fn scan_start(masking_base: u64, base: u64, image: Option<(u64, u64)>, end: u64) -> Option<(u64, u64)> {
    match image {
        Some((through, erased)) => {
            if through < base { return Some((masking_base, base)); }
            if through > end || erased > through || through == u64::MAX { return None; }
            let last = if masking_base < erased { erased } else { masking_base };
            Some((last, through + 1))
        }
        None => Some((masking_base, base)),
    }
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
