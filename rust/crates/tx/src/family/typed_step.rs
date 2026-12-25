//! Pure verified validation and classification steps carved from `tx/src/family/typed.rs`.
//!
//! Covers index-option consistency, domain partitioning, membership selector exclusivity,
//! place-set union selector classification, stage owner & global key bounds, mutation & write
//! wire-shape gates, scoped uniqueness awaiting detection, and folded expiry bounds.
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

/// Classification of one place-set union selector wire message.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnionSelectorVerdict {
    ExactDestination,
    Indexed,
    IndexedIntervals,
    InvalidResidual,
    InvalidIntervalMembership,
    InvalidShape,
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

/// A whole (unpartitioned) domain must name no partition columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (partitioned || partition_columns_empty),
))]
pub fn domain_partition_valid(partitioned: bool, partition_columns_empty: bool) -> bool {
    partitioned || partition_columns_empty
}

/// A membership group cannot accompany an ordered selector (prefix or range).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_ordered_selector && !group_empty),
))]
pub fn membership_group_conflicts_ordered(has_ordered_selector: bool, group_empty: bool) -> bool {
    has_ordered_selector && !group_empty
}

/// Classifies a wire `PlaceSetUnion` selector into its valid shape or exact refusal cause.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ExactDestination <==> (has_exact && !has_family && !has_membership && !has_interval_set),
        out is Indexed <==> (!has_exact && has_family && !family_empty && has_membership && !has_interval_set && residual_none),
        out is InvalidResidual <==> (!has_exact && has_family && !family_empty && has_membership && !has_interval_set && !residual_none),
        out is IndexedIntervals <==> (
            !has_exact && !has_family && has_membership && has_interval_set
            && residual_none && ordered_selector_none && group_empty
        ),
        out is InvalidIntervalMembership <==> (
            !has_exact && !has_family && has_membership && has_interval_set
            && !(residual_none && ordered_selector_none && group_empty)
        ),
        out is InvalidShape <==> (
            !(has_exact && !has_family && !has_membership && !has_interval_set)
            && !(!has_exact && has_family && !family_empty && has_membership && !has_interval_set)
            && !(!has_exact && !has_family && has_membership && has_interval_set)
        ),
))]
pub fn union_selector_verdict(
    has_exact: bool,
    has_family: bool,
    family_empty: bool,
    has_membership: bool,
    has_interval_set: bool,
    residual_none: bool,
    ordered_selector_none: bool,
    group_empty: bool,
) -> UnionSelectorVerdict {
    if has_exact && !has_family && !has_membership && !has_interval_set {
        UnionSelectorVerdict::ExactDestination
    } else if !has_exact && has_family && !family_empty && has_membership && !has_interval_set {
        if !residual_none {
            UnionSelectorVerdict::InvalidResidual
        } else {
            UnionSelectorVerdict::Indexed
        }
    } else if !has_exact && !has_family && has_membership && has_interval_set {
        if !residual_none || !ordered_selector_none || !group_empty {
            UnionSelectorVerdict::InvalidIntervalMembership
        } else {
            UnionSelectorVerdict::IndexedIntervals
        }
    } else {
        UnionSelectorVerdict::InvalidShape
    }
}

/// Whether a stage lease owner byte slice fits within `max_owner_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (owner_len <= max_owner_bytes),
))]
pub fn stage_owner_len_valid(owner_len: usize, max_owner_bytes: usize) -> bool {
    owner_len <= max_owner_bytes
}

/// Whether a named global key is nonempty and fits within `max_key_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (key_len >= 1 && key_len <= max_key_bytes),
))]
pub fn global_key_len_valid(key_len: usize, max_key_bytes: usize) -> bool {
    key_len >= 1 && key_len <= max_key_bytes
}

/// Outer bound debits on a wire `Mutation` are only permitted on `Put` or `PutBound`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (bound_debits_empty || is_put),
))]
pub fn outer_bound_debits_allowed(bound_debits_empty: bool, is_put: bool) -> bool {
    bound_debits_empty || is_put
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

/// A `PrepareIndex` target definition must retain no custom visibility or uncovered fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_visibility && uncovered_empty),
))]
pub fn prepare_index_coverage_valid(has_visibility: bool, uncovered_empty: bool) -> bool {
    !has_visibility && uncovered_empty
}

/// Whether a wire `ScopedUnique` represents an awaiting address (no held log, through, or tuples).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_held_log && !has_held_through && tuples_empty),
))]
pub fn scoped_unique_is_awaiting(
    has_held_log: bool,
    has_held_through: bool,
    tuples_empty: bool,
) -> bool {
    !has_held_log && !has_held_through && tuples_empty
}

/// Whether a `Submit` carries any request premises (guards or alternative condition).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!guards_empty || has_alternative),
))]
pub fn has_request_premises(guards_empty: bool, has_alternative: bool) -> bool {
    !guards_empty || has_alternative
}

/// Whether a decoded cancelled deadline's armed schedule has a non-nil event id and valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!event_id_nil && time_valid),
))]
pub fn cancelled_deadline_valid(event_id_nil: bool, time_valid: bool) -> bool {
    !event_id_nil && time_valid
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
