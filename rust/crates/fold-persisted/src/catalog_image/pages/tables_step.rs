//! Pure verified refcount, residency, pruning, and publication-pin steps for `catalog/pages/tables.rs`.
//!
//! Covers live-descriptor object refcount decrements, slot equality, changed-page detection,
//! leaf identity reuse, publication pin matching, pruning-horizon coverage checks,
//! retiring-lifetime forgettable thresholds, cold-erasure admitted versions, and resident-trie guards.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Saturating decrement of a live-descriptor object occurrence count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        count > 0usize ==> out as int == count as int - 1,
        count == 0usize ==> out == 0usize,
))]
pub fn refcount_decrement(count: usize) -> usize {
    if count > 0 {
        count - 1
    } else {
        0
    }
}

/// Whether a decremented object occurrence count has reached zero and must be removed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count == 0usize),
))]
pub fn refcount_is_zero(count: usize) -> bool {
    count == 0
}

/// Whether two table slots have identical checkpoint identity (scalars and page ref).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scalars_eq && page_eq),
))]
pub fn table_slot_equal(scalars_eq: bool, page_eq: bool) -> bool {
    scalars_eq && page_eq
}

/// Whether a table's stored page reference changed between two `TopTables` snapshots.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !old_page_eq_new,
))]
pub fn table_page_changed(old_page_eq_new: bool) -> bool {
    !old_page_eq_new
}

/// Whether a leaf shares its previous page identity by pointer equality on the leaf or both maps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (arc_ptr_eq || (live_ptr_eq && life_ptr_eq)),
))]
pub fn leaf_unchanged(arc_ptr_eq: bool, live_ptr_eq: bool, life_ptr_eq: bool) -> bool {
    arc_ptr_eq || (live_ptr_eq && life_ptr_eq)
}

/// Whether a pinned publication target matches the current catalog database and schema table entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (db_eq && entry_eq),
))]
pub fn replacement_matches_catalog(db_eq: bool, entry_eq: bool) -> bool {
    db_eq && entry_eq
}

/// Whether a held publication body matches the slot's authenticated cache key and leaf counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (key_eq && counts_eq),
))]
pub fn publication_pin_matches(key_eq: bool, counts_eq: bool) -> bool {
    key_eq && counts_eq
}

/// Whether a catalog's read floor and image completeness satisfy a requested pruning horizon.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (read_floor >= horizon && image_complete),
))]
pub fn history_floor_covers_horizon(
    read_floor: i64,
    horizon: i64,
    image_complete: bool,
) -> bool {
    read_floor >= horizon && image_complete
}

/// Whether a table's recorded pruning watermark falls below `horizon` and requires checking for live files.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match pruned_through {
            Some(p) => p < horizon,
            None => true,
        },
))]
pub fn table_needs_pruning_check(pruned_through: Option<i64>, horizon: i64) -> bool {
    match pruned_through {
        Some(p) => p < horizon,
        None => true,
    }
}

/// Whether a table holds enough retiring file lifetimes to be considered for forgetting on a root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retiring >= threshold),
))]
pub fn table_retiring_eligible(retiring: u64, threshold: u64) -> bool {
    retiring >= threshold
}

/// Computes the admitted version of an offloaded cold erasure file (`admitted` if same producer, else `0`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same_producer ==> out == admitted,
        !same_producer ==> out == 0u64,
))]
pub fn cold_admitted_version(same_producer: bool, admitted: u64) -> u64 {
    if same_producer {
        admitted
    } else {
        0
    }
}

/// Whether `resident_tries` may answer synchronously without following async successors.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_slot || no_successors_apply),
))]
pub fn resident_tries_allowed(has_slot: bool, no_successors_apply: bool) -> bool {
    !has_slot || no_successors_apply
}
