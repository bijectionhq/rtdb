//! Pure verified validation and classification steps carved from `tx/src/family/typed.rs`.
//!
//! Covers index-option consistency, membership selector exclusivity,
//! stage owner & global key bounds, mutation & write
//! wire-shape gates, and folded expiry bounds.
//!
//! `verification/verus/w8_tx_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Consistency verdict for index-kind-specific wire options.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IndexOptionsVerdict {
    Valid,
    RequiresText,
    RequiresVector,
    RequiresSpatial,
}

/// Classification of a decoded `Kind::Define` mutation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DefineMutationKind {
    WithCoverage,
    Governed,
    Plain,
}

/// Checks that text, vector, and spatial wire index options accompany their matching index kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RequiresText <==> (!is_text && !text_opts_empty),
        out is RequiresVector <==> (!(!is_text && !text_opts_empty) && !is_vector && !vector_opts_empty),
        out is RequiresSpatial <==> (
            !(!is_text && !text_opts_empty)
            && !(!is_vector && !vector_opts_empty)
            && !is_spatial && !spatial_opts_empty
        ),
        out is Valid <==> (
            (is_text || text_opts_empty)
            && (is_vector || vector_opts_empty)
            && (is_spatial || spatial_opts_empty)
        ),
))]
pub fn index_options_consistent(
    is_text: bool,
    text_opts_empty: bool,
    is_vector: bool,
    vector_opts_empty: bool,
    is_spatial: bool,
    spatial_opts_empty: bool,
) -> IndexOptionsVerdict {
    if !is_text && !text_opts_empty {
        IndexOptionsVerdict::RequiresText
    } else if !is_vector && !vector_opts_empty {
        IndexOptionsVerdict::RequiresVector
    } else if !is_spatial && !spatial_opts_empty {
        IndexOptionsVerdict::RequiresSpatial
    } else {
        IndexOptionsVerdict::Valid
    }
}

/// A membership group cannot accompany an ordered selector (prefix or range).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_ordered_selector && !group_empty),
))]
pub fn membership_group_conflicts_ordered(has_ordered_selector: bool, group_empty: bool) -> bool {
    has_ordered_selector && !group_empty
}

/// Accept the entire wire geometry, including the last byte allowed by the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes@.len() <= limit { Some(bytes) } else { None },
))]
pub(super) fn bounded_wkb(bytes: Vec<u8>, limit: usize) -> Option<Vec<u8>> {
    if bytes.len() <= limit { Some(bytes) } else { None }
}

/// Whether a named global key is nonempty and fits within `max_key_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (key_len >= 1 && key_len <= max_key_bytes),
))]
pub fn global_key_len_valid(key_len: usize, max_key_bytes: usize) -> bool {
    key_len >= 1 && key_len <= max_key_bytes
}

/// Classifies a decoded `Define` mutation from its coverage and visibility fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WithCoverage <==> !uncovered_empty,
        out is Governed <==> (uncovered_empty && has_visibility),
        out is Plain <==> (uncovered_empty && !has_visibility),
))]
pub fn define_mutation_kind(uncovered_empty: bool, has_visibility: bool) -> DefineMutationKind {
    if !uncovered_empty {
        DefineMutationKind::WithCoverage
    } else if has_visibility {
        DefineMutationKind::Governed
    } else {
        DefineMutationKind::Plain
    }
}

/// Whether staged index names in an evolving lineage are pairwise distinct.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (unique_staged_len == raw_staged_len),
))]
pub fn staged_indexes_unique(unique_staged_len: usize, raw_staged_len: usize) -> bool {
    unique_staged_len == raw_staged_len
}

/// Whether a kept carry group matches its event's place and stays within the column bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (place_matches && sums_len <= max_columns),
))]
pub fn kept_group_valid(place_matches: bool, sums_len: usize, max_columns: usize) -> bool {
    place_matches && sums_len <= max_columns
}

/// Whether a folded expiry wire message carries a valid place and at least one expired event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (place_len >= 1 && place_len <= max_key_bytes && !events_empty),
))]
pub fn folded_expiry_header_valid(
    place_len: usize,
    max_key_bytes: usize,
    events_empty: bool,
) -> bool {
    place_len >= 1 && place_len <= max_key_bytes && !events_empty
}

/// Whether one expired event key belongs to the fold's place, is bounded, and strictly ascends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (place_matches && id_len >= 1 && id_len <= max_key_bytes && strictly_ascending),
))]
pub fn folded_expiry_key_valid(
    place_matches: bool,
    id_len: usize,
    max_key_bytes: usize,
    strictly_ascending: bool,
) -> bool {
    place_matches && id_len >= 1 && id_len <= max_key_bytes && strictly_ascending
}

/// A retract valid-time interval must be strictly nonempty (`from < to`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (from < to),
))]
pub fn retract_interval_nonempty(from: i64, to: i64) -> bool {
    from < to
}

/// A sweep's `EndExpiries` write must name at least one ended expiry timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (expiries_len >= 1),
))]
pub fn end_expiries_nonempty(expiries_len: usize) -> bool {
    expiries_len >= 1
}

/// An interval set supplies all bounds on its members, leaving the shared registry unqualified.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (group_len == 0 && !ordered),
))]
pub(super) fn interval_registry_valid(group_len: usize, ordered: bool) -> bool {
    !ordered && group_len == 0
}
