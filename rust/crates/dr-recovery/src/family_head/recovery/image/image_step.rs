//! Pure decisions for image.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn valid_extent(nil: bool, count: usize) -> bool { !nil && count > 0 }
pub(crate) open spec fn canonical(finished: bool, valid: bool) -> bool { finished && valid }

// lean-link: certified_cut = RTDB.System.RegionReturn.completeBase
pub(crate) open spec fn base_contents_spec(root: usize, erases: usize) -> bool {
    root > 0 && erases > 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (within != Some(false))))]
pub(crate) fn audience_valid(within: Option<bool>) -> bool {
    match within { Some(valid) => valid, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nil && position > 0 && same_database && !minimum_time),
))]
pub(crate) fn base_coordinates(nil: bool, position: u64, same_database: bool, minimum_time: bool) -> bool {
    !nil && position != 0 && same_database && !minimum_time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == base_contents_spec(root, erases)))]
pub(crate) fn base_contents(root: usize, erases: usize) -> bool {
    root != 0 && erases != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (effects_ordered && units_ordered && !empty_name && birth_valid && admits_destroyed),
))]
pub(crate) fn base_catalog(
    effects_ordered: bool, units_ordered: bool, empty_name: bool, birth_valid: bool, admits_destroyed: bool,
) -> bool {
    effects_ordered && units_ordered && !empty_name && birth_valid && admits_destroyed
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> (first is Some && last is Some),
        out matches Some((a, b)) ==> (first == Some(a) && last == Some(b)),
))]
pub(crate) fn extent_bounds(first: Option<u64>, last: Option<u64>) -> Option<(u64, u64)> {
    match (first, last) {
        (Some(a), Some(b)) => Some((a, b)),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg(test)]
#[test]
fn suffix_inventory_requires_both_endpoints() {
    assert_eq!(extent_bounds(Some(3), Some(7)), Some((3, 7)));
    assert_eq!(extent_bounds(Some(3), None), None);
    assert_eq!(extent_bounds(None, Some(7)), None);
}
