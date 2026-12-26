//! Regional partner admission before exposure, writer wake and genesis confirmation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn permitted(spent: bool, release: bool) -> bool { spent == release }
pub open spec fn first(base: u64, empty: bool) -> bool { base == 1 && empty }
pub open spec fn initial(database: bool, base: u64, empty: bool) -> bool {
    database && first(base, empty)
}
pub open spec fn belongs(founder: u128, actual: u128) -> bool { actual == founder }

// lean-link: loss_view = RTDB.System.RegionLoss.destinationMatches
pub open spec fn destination_spec(cell: bool, region: bool) -> bool {
    region && cell
}

// lean-link: loss_view = RTDB.System.RegionLoss.freshReplacement
pub open spec fn replacement_spec(database: u128, named: bool) -> bool {
    database != 0 && !named
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (permitted(spent, release)),
))]
pub(crate) fn may_act(spent: bool, release: bool) -> bool {
    spent == release
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> destination_spec(cell, region), out <==> (cell && region),
))]
pub(crate) fn destination(cell: bool, region: bool) -> bool {
    cell && region
}

/// A lost database still occupies its identifier even when its cut was unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> replacement_spec(database, named),
))]
pub(crate) fn fresh_replacement(database: u128, named: bool) -> bool {
    !named && database != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> belongs(founder, lineage),
))]
pub(crate) fn lineage_matches(founder: u128, lineage: u128) -> bool {
    founder == lineage
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (root == Some(founder)),
))]
pub(crate) fn has_root(founder: u128, root: Option<u128>) -> bool {
    match root {
        Some(id) => lineage_matches(founder, id),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (root && empty),
))]
pub(crate) fn parked(root: bool, empty: bool) -> bool {
    root && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first(base, empty),
))]
pub(crate) fn first_segment(base: u64, empty: bool) -> bool {
    base == 1 && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> initial(database, base, empty),
))]
pub(crate) fn initial_head(database: bool, base: u64, empty: bool) -> bool {
    database && first_segment(base, empty)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && empty && fork),
))]
pub(crate) fn genesis_matches(database: bool, empty: bool, fork: bool) -> bool {
    database && empty && fork
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matches && opened),
))]
pub(crate) fn opens_import(matches: bool, opened: bool) -> bool {
    matches && opened
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admitted { None } else { Some(ended) },
))]
pub(crate) fn image_access(admitted: bool, ended: bool) -> Option<bool> {
    if admitted { None } else { Some(ended) }
}
