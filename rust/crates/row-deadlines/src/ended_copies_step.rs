//! Listing, expiry searches and bounded wake scans for ended deadlines.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_visit(left: usize, found: usize, most: usize) -> bool {
    left > 0 && found != most
}

pub open spec fn next_slot(left: usize, found: usize, most: usize) -> Option<usize> {
    if can_visit(left, found, most) { Some((left - 1) as usize) } else { None }
}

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
    ensures out <==> !reaction,
))]
pub(crate) fn application_row(reaction: bool) -> bool {
    !reaction
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!reaction && named),
))]
pub(crate) fn deadline_matches(reaction: bool, named: bool) -> bool {
    !reaction && named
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
    ensures out == next_slot(left, found, most),
))]
pub(crate) fn take_slot(left: usize, found: usize, most: usize) -> Option<usize> {
    if left == 0 || found == most { None } else { Some(left - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_live && same_retained),
))]
pub(crate) fn reuse_listing(same_live: bool, same_retained: bool) -> bool {
    same_live && same_retained
}
