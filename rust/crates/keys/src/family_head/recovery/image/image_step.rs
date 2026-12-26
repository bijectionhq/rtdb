//! Pure decisions for image.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn valid_extent(nil: bool, count: usize) -> bool { !nil && count > 0 }
pub(crate) open spec fn canonical(finished: bool, valid: bool) -> bool { finished && valid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selectors && ceilings),
))]
pub(crate) fn ordered_audience(selectors: bool, ceilings: bool) -> bool {
    selectors && ceilings
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_extent(nil, count),
))]
pub(crate) fn suffix_valid(nil: bool, count: usize) -> bool {
    !nil && count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == canonical(finished, valid),
))]
pub(crate) fn suffix_complete(finished: bool, valid: bool) -> bool {
    finished && valid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (physical == covered && logical == version),
))]
pub(crate) fn certified_positions(physical: u64, covered: u64, logical: u64, version: u64) -> bool {
    physical == covered && logical == version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (base_matches && cut_matches && time_matches),
))]
pub(crate) fn certified_source(base_matches: bool, cut_matches: bool, time_matches: bool) -> bool {
    base_matches && cut_matches && time_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (objects as int == suffixes as int + 1),
))]
pub(crate) fn inventory_size(objects: usize, suffixes: usize) -> bool {
    objects > 0 && objects - 1 == suffixes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && position == first && first == last),
))]
pub(crate) fn base_entry(same_database: bool, position: u64, first: u64, last: u64) -> bool {
    same_database && position == first && first == last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && first == Some(low) && last == Some(high)),
))]
pub(crate) fn suffix_entry(
    same_database: bool,
    first: Option<u64>,
    last: Option<u64>,
    low: u64,
    high: u64,
) -> bool {
    match (first, last) {
        (Some(start), Some(end)) => same_database && start == low && end == high,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (contiguous && version > previous && time >= prior),
))]
pub(crate) fn record_advances(
    contiguous: bool,
    version: u64,
    previous: u64,
    time: i64,
    prior: i64,
) -> bool {
    contiguous && version > previous && time >= prior
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > 0 && !slash && !nil_database && !nil_attempt),
))]
pub(crate) fn layout_valid(length: usize, slash: bool, nil_database: bool, nil_attempt: bool) -> bool {
    length > 0 && !slash && !nil_database && !nil_attempt
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match tail { Some(version) => version, None => base },
))]
pub(crate) fn capture_version(base: u64, tail: Option<u64>) -> u64 {
    match tail { Some(version) => version, None => base }
}
