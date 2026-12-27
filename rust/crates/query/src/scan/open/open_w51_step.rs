//! Scan admission, point acceleration and the conditions for distributing a primary scan.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn point_eligible(nullness_empty: bool, shared: bool, restricted: bool, sliced: bool) -> bool {
    nullness_empty && !(shared || restricted || sliced)
}

pub open spec fn claim_eligible(nullness_empty: bool, restricted: bool, admission_only: bool) -> bool {
    nullness_empty && !(restricted || admission_only)
}

pub open spec fn rank_needs_resolution(expires: bool, pushed: bool, predicates: bool, points: bool) -> bool {
    points || predicates || pushed || expires
}

pub open spec fn fragment_eligible(
    points: bool, text: bool, partitions: usize, overlays: bool, transaction: bool,
) -> bool {
    partitions == 1 && !(points || text || overlays || transaction)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> point_eligible(nullness_empty, shared, restricted, sliced),
))]
pub(super) fn accelerate(nullness_empty: bool, shared: bool, restricted: bool, sliced: bool) -> bool {
    nullness_empty && !shared && !restricted && !sliced
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> claim_eligible(nullness_empty, restricted, admission_only),
))]
pub(super) fn can_claim(nullness_empty: bool, restricted: bool, admission_only: bool) -> bool {
    !admission_only && nullness_empty && !restricted
}

// A row that can disappear during resolution cannot witness an early rank cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rank_needs_resolution(expires, pushed, predicates, points),
))]
pub(super) fn residual(expires: bool, pushed: bool, predicates: bool, points: bool) -> bool {
    expires || pushed || predicates || points
}

// Called for an existing partition of the pinned database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires partitions > 0,
    ensures out <==> fragment_eligible(points, text, partitions, overlays, transaction),
))]
pub(super) fn can_split(points: bool, text: bool, partitions: usize, overlays: bool, transaction: bool) -> bool {
    !points && !text && partitions == 1 && !overlays && !transaction
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (database as int + schema as int + table as int + 4096 > usize::MAX as int),
        out matches Some(n) ==> n as int == database as int + schema as int + table as int + 4096,
))]
pub(super) fn scan_bytes(database: usize, schema: usize, table: usize) -> Option<usize> {
    let names = match database.checked_add(schema) {
        Some(n) => n,
        None => return None,
    };
    let labels = match names.checked_add(table) {
        Some(n) => n,
        None => return None,
    };
    labels.checked_add(4096)
}
