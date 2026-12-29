//! Route reservations and replacement of changed parts of the resident catalog.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

// A radix leaf introduces at most one fork. Both directions of the
// prefix/name index reserve room for partially filled persistent map nodes.
pub(super) const ROUTE: usize = 2 * 2 * 3 * 112;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn capped(bytes: int) -> usize {
    if bytes > usize::MAX { usize::MAX } else { bytes as usize }
}

pub(super) open spec fn routes(entries: usize, manifest: bool) -> usize {
    capped((entries as int + if manifest { 1int } else { 0int }) * ROUTE)
}

pub(super) open spec fn revised(held: usize, removed: usize, added: usize) -> Option<usize> {
    if removed > held { None } else { Some(capped(held - removed + added)) }
}

}

/// Each block or edit time has a route. A resident manifest has one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == routes(entries, manifest)))]
pub(super) fn route_bytes(entries: usize, manifest: bool) -> usize {
    let count = if manifest { entries.saturating_add(1) } else { entries };
    count.saturating_mul(ROUTE)
}

/// New charges cannot cover a shortfall in the old catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == revised(held, removed, added)))]
pub(super) fn revised_total(held: usize, removed: usize, added: usize) -> Option<usize> {
    match held.checked_sub(removed) {
        Some(kept) => Some(kept.saturating_add(added)),
        None => None,
    }
}

/// A saturated counter cannot be debited without recounting its survivors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held < usize::MAX { Some(held) } else { None },
))]
pub(super) fn exact_charge(held: usize) -> Option<usize> {
    if held == usize::MAX { None } else { Some(held) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held == usize::MAX || removed > held { None }
           else { Some(capped(held - removed + added)) },
))]
pub(super) fn catalog_delta(held: usize, removed: usize, added: usize) -> Option<usize> {
    if let Some(bytes) = exact_charge(held) {
        revised_total(bytes, removed, added)
    } else {
        None
    }
}

/// An edit time is live exactly while its version still has an event.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !has_event))]
pub(super) fn orphaned_time(has_event: bool) -> bool {
    !has_event
}
