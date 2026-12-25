//! Pure verified state-decision and bitmask steps for `zone_map.rs`.
//!
//! Covers label-coverage eligibility, empty-page flag checks, erasure-unit containment
//! gating, closed-unit query compilation, event-observation classification, compact
//! dictionary slot sharing, and label-cell presence checks.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a compiled query's label clause alone decides visibility on a page with `flags`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_clause && domain_matches && (flags & unlabeled_flag) == 0u32),
))]
pub fn covers_labels_valid(
    has_clause: bool,
    domain_matches: bool,
    flags: u32,
    unlabeled_flag: u32,
) -> bool {
    has_clause && domain_matches && (flags & unlabeled_flag) == 0
}

/// Whether a `PageZoneMap`'s flag word carries the empty-page bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((flags & empty_flag) != 0u32),
))]
pub fn page_is_empty(flags: u32, empty_flag: u32) -> bool {
    (flags & empty_flag) != 0
}

/// Whether a non-empty unit set can match a page whose summary admits its union bitmask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!units_empty && summary_holds),
))]
pub fn may_contain_units_check(units_empty: bool, summary_holds: bool) -> bool {
    !units_empty && summary_holds
}

/// Whether closed-unit pruning is automatically enabled for a given digest list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !digests_empty,
))]
pub fn closed_units_enabled(digests_empty: bool) -> bool {
    !digests_empty
}

/// Selects the compiled closed-unit Bloom mask when pruning is enabled, or `0` when disabled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        prune_closed_units ==> out == mask,
        !prune_closed_units ==> out == 0u64,
))]
pub fn compile_closed_unit_bloom(prune_closed_units: bool, mask: u64) -> u64 {
    if prune_closed_units {
        mask
    } else {
        0
    }
}

/// Whether a slice of stored events is empty and should yield `PageZoneMap::empty()`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == 0usize),
))]
pub fn stored_events_is_empty(len: usize) -> bool {
    len == 0
}

/// Whether an observed label slice is non-empty and originates from the page's consistent label column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!label_empty && same_label_column),
))]
pub fn observe_label_valid(label_empty: bool, same_label_column: bool) -> bool {
    !label_empty && same_label_column
}

/// Event operation routing inside `PageZoneMapBuilder::observe`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ObserveOpKind {
    Put,
    Erase,
    Control,
}

/// Classifies an `EventOp` into `Put`, `Erase`, or `Control` (`Delete` / `Redacted`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Put <==> is_put,
        out is Erase <==> (!is_put && is_erase),
        out is Control <==> (!is_put && !is_erase),
))]
pub fn observe_op_kind(is_put: bool, is_erase: bool) -> ObserveOpKind {
    if is_put {
        ObserveOpKind::Put
    } else if is_erase {
        ObserveOpKind::Erase
    } else {
        ObserveOpKind::Control
    }
}

/// Whether a split key's place prefix is non-empty and therefore usable as a place label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !place_empty,
))]
pub fn place_bytes_valid(place_empty: bool) -> bool {
    !place_empty
}

/// Whether a physical Arrow cell is neither null nor undefined and may supply label bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_null && !is_undefined),
))]
pub fn cell_label_present(is_null: bool, is_undefined: bool) -> bool {
    !is_null && !is_undefined
}

/// Whether a compiled query shares slot indices with a directory's label lattice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!both_compact || same_stems),
))]
pub fn shares_compact_slots(both_compact: bool, same_stems: bool) -> bool {
    !both_compact || same_stems
}

/// Whether a `ZoneMapDecision` allows a page to match (`MayMatch`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_may_match,
))]
pub fn decision_may_match(is_may_match: bool) -> bool {
    is_may_match
}
