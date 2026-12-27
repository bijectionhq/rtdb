//! Listing, checkpoint scrubbing and expiry searches for ended deadlines.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn keep_searching(scoped: bool, found: bool) -> bool {
    scoped || !found
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count < round),
))]
pub(crate) fn list_more(count: usize, round: usize) -> bool {
    count < round
}

/// A checkpoint or its directory needs rewriting exactly when there are edits to apply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (edits > 0),
))]
pub(crate) fn scrub_needed(edits: usize) -> bool {
    edits != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if objects * per_object + 4096 > usize::MAX { usize::MAX as int }
        else { objects * per_object + 4096 },
))]
pub(crate) fn listing_bytes(objects: usize, per_object: usize) -> usize {
    match objects.checked_mul(per_object) {
        Some(bytes) if bytes <= usize::MAX - 4096 => bytes + 4096,
        Some(_) => usize::MAX,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named != Some(false)),
))]
pub(crate) fn include_expiry(named: Option<bool>) -> bool {
    match named { Some(matches) => matches, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> keep_searching(scoped, found),
))]
pub(crate) fn visit_expiries(scoped: bool, found: bool) -> bool {
    !found || scoped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_live && same_retained),
))]
pub(crate) fn reuse_listing(same_live: bool, same_retained: bool) -> bool {
    same_live && same_retained
}
