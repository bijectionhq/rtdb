//! Pure verified decision steps for `publish_record.rs`.
//!
//! Covers cold-compartment sealing invariants, physical-object seal validation,
//! file-class projection, source row-account gating, derivation/backfill validation,
//! cold replacement/successor decoding rules, and publication shape invariants.
//!
//! `verification/verus/coord_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum sealed object index within a keyring (`u16::MAX` as `u32`).
pub const MAX_SEALED_OBJECT: u32 = 65_535;
/// Maximum sealed page count per keyring object (`1 << 16`).
pub const MAX_SEALED_PAGES: u32 = 65_536;

/// Verifies the invariants of a published file's cold-compartment seal and unit count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (ring_matches && meta_object == 1 && seal_keyring_matches
            && seal_object == 0 && !has_run_index && unit_count == Some(1u64)),
))]
pub fn cold_compartment_valid(
    ring_matches: bool,
    meta_object: u16,
    seal_keyring_matches: bool,
    seal_object: u16,
    has_run_index: bool,
    unit_count: Option<u64>,
) -> bool {
    ring_matches
        && meta_object == 1
        && seal_keyring_matches
        && seal_object == 0
        && !has_run_index
        && matches!(unit_count, Some(1))
}

/// Checks that a published file's optional unit-set object and unit count agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((has_unit_set && (unit_count matches Some(c) && c > 0))
            || (!has_unit_set && unit_count is None)),
))]
pub fn unit_set_cardinality_valid(has_unit_set: bool, unit_count: Option<u64>) -> bool {
    match (has_unit_set, unit_count) {
        (true, Some(count)) => count > 0,
        (false, None) => true,
        _ => false,
    }
}

/// Validation outcome for a physical object's `SealedUnder` metadata.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SealShapeVerdict {
    Valid,
    BadLineage,
    BadKeyring,
    BadObject,
    BadPages,
    HasOverlay,
}

/// Validates a published physical object's seal dimensions and absence of overlay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BadLineage <==> lineage_len != 16,
        out is BadKeyring <==> lineage_len == 16 && keyring_len != 16,
        out is BadObject <==> lineage_len == 16 && keyring_len == 16 && object > MAX_SEALED_OBJECT,
        out is BadPages <==> lineage_len == 16 && keyring_len == 16 && object <= MAX_SEALED_OBJECT
            && (pages == 0 || pages > MAX_SEALED_PAGES),
        out is HasOverlay <==> lineage_len == 16 && keyring_len == 16 && object <= MAX_SEALED_OBJECT
            && pages >= 1 && pages <= MAX_SEALED_PAGES && has_overlay,
        out is Valid <==> lineage_len == 16 && keyring_len == 16 && object <= MAX_SEALED_OBJECT
            && pages >= 1 && pages <= MAX_SEALED_PAGES && !has_overlay,
))]
pub fn seal_shape_verdict(
    lineage_len: usize,
    keyring_len: usize,
    object: u32,
    pages: u32,
    has_overlay: bool,
) -> SealShapeVerdict {
    if lineage_len != 16 {
        SealShapeVerdict::BadLineage
    } else if keyring_len != 16 {
        SealShapeVerdict::BadKeyring
    } else if object > MAX_SEALED_OBJECT {
        SealShapeVerdict::BadObject
    } else if pages == 0 || pages > MAX_SEALED_PAGES {
        SealShapeVerdict::BadPages
    } else if has_overlay {
        SealShapeVerdict::HasOverlay
    } else {
        SealShapeVerdict::Valid
    }
}

/// Catalog file class derived from a trie key's level and recency.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FileClassTag {
    L0,
    Current,
    Historical,
}

/// Maps a trie key's level and recency presence to its catalog `FileClass`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is L0 <==> level == 0,
        out is Current <==> level > 0 && !has_recency,
        out is Historical <==> level > 0 && has_recency,
))]
pub fn file_class_of(level: usize, has_recency: bool) -> FileClassTag {
    if level == 0 {
        FileClassTag::L0
    } else if !has_recency {
        FileClassTag::Current
    } else {
        FileClassTag::Historical
    }
}

/// Expected count of row-account tallies carried by a publication record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        !moves && has_tail ==> inputs < usize::MAX,
    ensures
        moves ==> out == 0,
        !moves && !has_tail ==> out == inputs,
        !moves && has_tail ==> out == inputs + 1,
))]
pub fn expected_source_count(moves: bool, inputs: usize, has_tail: bool) -> usize {
    if moves {
        0
    } else if has_tail {
        inputs + 1
    } else {
        inputs
    }
}

/// Validation gate for rewrite-only bounds (`retry_floor` and `dropped_below`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RewriteBoundsGate {
    Allowed,
    RetryFloorNotRewrite,
    DroppedBelowNotRewrite,
}

/// Ensures `retry_floor` and `dropped_below` appear only on a data rewrite with inputs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RetryFloorNotRewrite <==> has_retry_floor && (moves || !has_inputs),
        out is DroppedBelowNotRewrite <==> !(has_retry_floor && (moves || !has_inputs))
            && has_dropped_below && (moves || !has_inputs),
        out is Allowed <==> (!has_retry_floor || (!moves && has_inputs))
            && (!has_dropped_below || (!moves && has_inputs)),
))]
pub fn rewrite_bounds_gate(
    has_retry_floor: bool,
    has_dropped_below: bool,
    moves: bool,
    has_inputs: bool,
) -> RewriteBoundsGate {
    if has_retry_floor && (moves || !has_inputs) {
        RewriteBoundsGate::RetryFloorNotRewrite
    } else if has_dropped_below && (moves || !has_inputs) {
        RewriteBoundsGate::DroppedBelowNotRewrite
    } else {
        RewriteBoundsGate::Allowed
    }
}

/// A derivation carries either intrinsic artefacts or one index backfill, never both or neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (artefacts_empty != !has_index_backfill),
))]
pub fn derivation_shape_valid(artefacts_empty: bool, has_index_backfill: bool) -> bool {
    artefacts_empty == has_index_backfill
}

/// Classification of an `IndexBackfill` outcome for ordering and validation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BackfillOutcomeKind {
    Runs,
    TransientFailure,
    RowFailure,
    Missing,
}

/// Whether `later` supersedes `held` for the same projection section.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (((held is TransientFailure || held is RowFailure) && later is Runs)
            || (held is TransientFailure && later is RowFailure)),
))]
pub fn backfill_yields(held: BackfillOutcomeKind, later: BackfillOutcomeKind) -> bool {
    match (held, later) {
        (BackfillOutcomeKind::TransientFailure | BackfillOutcomeKind::RowFailure, BackfillOutcomeKind::Runs) => true,
        (BackfillOutcomeKind::TransientFailure, BackfillOutcomeKind::RowFailure) => true,
        _ => false,
    }
}

/// Checks that an `IndexBackfill` outcome carries well-formed runs or failure marker metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((kind is Runs && non_empty_runs)
            || ((kind is TransientFailure || kind is RowFailure)
                && has_marker && non_empty_code && row_len_ok)),
))]
pub fn backfill_outcome_valid(
    kind: BackfillOutcomeKind,
    non_empty_runs: bool,
    has_marker: bool,
    non_empty_code: bool,
    row_len_ok: bool,
) -> bool {
    match kind {
        BackfillOutcomeKind::Runs => non_empty_runs,
        BackfillOutcomeKind::TransientFailure | BackfillOutcomeKind::RowFailure => {
            has_marker && non_empty_code && row_len_ok
        }
        BackfillOutcomeKind::Missing => false,
    }
}

/// Validates that a cold replacement's erase proof covers exactly erases after its oldest input through `settled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (asked_through == settled
            && (first_line matches Some(pos) && pos > oldest_admission)),
))]
pub fn cold_asked_valid(
    asked_through: u64,
    settled: u64,
    first_line: Option<u64>,
    oldest_admission: u64,
) -> bool {
    if asked_through != settled {
        return false;
    }
    match first_line {
        Some(pos) => pos > oldest_admission,
        None => false,
    }
}

/// Eligibility gate for each run entry inside a cold manifest offload.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColdEntryGate {
    Eligible,
    MissingMetadata,
    NotGraduatedHistorical,
}

/// Checks whether a catalog trie is eligible for inclusion in a cold replacement manifest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingMetadata <==> (!has_metadata_obj || !has_metadata_size),
        out is NotGraduatedHistorical <==> (has_metadata_obj && has_metadata_size
            && (has_run_index || has_view || level == 0)),
        out is Eligible <==> (has_metadata_obj && has_metadata_size
            && !has_run_index && !has_view && level > 0),
))]
pub fn cold_entry_eligible(
    has_metadata_obj: bool,
    has_metadata_size: bool,
    has_run_index: bool,
    has_view: bool,
    level: usize,
) -> ColdEntryGate {
    if !has_metadata_obj || !has_metadata_size {
        ColdEntryGate::MissingMetadata
    } else if has_run_index || has_view || level == 0 {
        ColdEntryGate::NotGraduatedHistorical
    } else {
        ColdEntryGate::Eligible
    }
}

/// Validates that a cold replacement retires its manifest inputs cleanly with no extraneous rewrite fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_tail && outputs_empty && !has_horizon && !has_absorbs_erase
            && unique_inputs == total_inputs && entry_count == unique_inputs
            && !manifest_self_ref && keys_match && erases_consistent),
))]
#[allow(clippy::too_many_arguments)]
pub fn cold_replacement_shape_valid(
    has_tail: bool,
    outputs_empty: bool,
    has_horizon: bool,
    has_absorbs_erase: bool,
    unique_inputs: usize,
    total_inputs: usize,
    entry_count: usize,
    manifest_self_ref: bool,
    keys_match: bool,
    erases_consistent: bool,
) -> bool {
    !has_tail
        && outputs_empty
        && !has_horizon
        && !has_absorbs_erase
        && unique_inputs == total_inputs
        && entry_count == unique_inputs
        && !manifest_self_ref
        && keys_match
        && erases_consistent
}

/// Classifies the single change carried by a `ColdSuccessor`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColdSuccessorMode {
    Sections,
    EraseSettled,
    Invalid,
}

/// A cold successor carries either index sections or an erase settlement, never both or neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Sections <==> !runs_empty && !has_settled,
        out is EraseSettled <==> runs_empty && has_settled,
        out is Invalid <==> (runs_empty == !has_settled),
))]
pub fn cold_successor_mode(runs_empty: bool, has_settled: bool) -> ColdSuccessorMode {
    match (runs_empty, has_settled) {
        (false, false) => ColdSuccessorMode::Sections,
        (true, true) => ColdSuccessorMode::EraseSettled,
        _ => ColdSuccessorMode::Invalid,
    }
}

/// Validates that a cold erase settlement advances strictly past the predecessor's settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (settled_through > pred_settled
            && match first_line { Some(pos) => pos > pred_settled, None => true }),
))]
pub fn cold_erase_advance_valid(
    settled_through: u64,
    pred_settled: u64,
    first_line: Option<u64>,
) -> bool {
    if settled_through <= pred_settled {
        return false;
    }
    match first_line {
        Some(pos) => pos > pred_settled,
        None => true,
    }
}

/// A cold successor manifest object key must be distinct from the predecessor and all referenced objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!same_key && !in_pred && !in_succ),
))]
pub fn cold_successor_fresh(same_key: bool, in_pred: bool, in_succ: bool) -> bool {
    !same_key && !in_pred && !in_succ
}

/// Classifies the cold-archive change field on a publication record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColdChangeMode {
    None,
    Offload,
    Successor,
    Conflict,
}

/// A publication may carry at most one of `cold_replacement` and `cold_successor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> !has_replacement && !has_successor,
        out is Offload <==> has_replacement && !has_successor,
        out is Successor <==> !has_replacement && has_successor,
        out is Conflict <==> has_replacement && has_successor,
))]
pub fn cold_change_mode(has_replacement: bool, has_successor: bool) -> ColdChangeMode {
    match (has_replacement, has_successor) {
        (false, false) => ColdChangeMode::None,
        (true, false) => ColdChangeMode::Offload,
        (false, true) => ColdChangeMode::Successor,
        (true, true) => ColdChangeMode::Conflict,
    }
}

/// Validation gate for derived publications and index backfills.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DerivedPubGate {
    Allowed,
    InvalidBackfillCardinality,
    MixedWithDataFields,
}

/// Checks backfill cardinality and exclusivity between derived and data-rewrite fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidBackfillCardinality <==> (has_backfill && (derivation_count != 1 || retirement_count > 0)),
        out is MixedWithDataFields <==> !(has_backfill && (derivation_count != 1 || retirement_count > 0))
            && (derivation_count > 0 || retirement_count > 0) && has_data_fields,
        out is Allowed <==> !(has_backfill && (derivation_count != 1 || retirement_count > 0))
            && !((derivation_count > 0 || retirement_count > 0) && has_data_fields),
))]
pub fn derived_publication_gate(
    has_backfill: bool,
    derivation_count: usize,
    retirement_count: usize,
    has_data_fields: bool,
) -> DerivedPubGate {
    if has_backfill && (derivation_count != 1 || retirement_count > 0) {
        DerivedPubGate::InvalidBackfillCardinality
    } else if (derivation_count > 0 || retirement_count > 0) && has_data_fields {
        DerivedPubGate::MixedWithDataFields
    } else {
        DerivedPubGate::Allowed
    }
}

/// Validates that a pruning horizon only accompanies a nonempty rewrite with no second horizon or tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_pruning || (!has_horizon && !has_tail && has_inputs)),
))]
pub fn pruning_horizon_valid(
    has_pruning: bool,
    has_horizon: bool,
    has_tail: bool,
    has_inputs: bool,
) -> bool {
    !has_pruning || (!has_horizon && !has_tail && has_inputs)
}

/// A flush tail interval `(lower, upper]` must be strictly increasing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> lower < upper,
))]
pub fn tail_bounds_valid(lower: u64, upper: u64) -> bool {
    lower < upper
}

/// Cold publications must fit within the single-record size budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_cold || encoded_len <= max_bytes),
))]
pub fn cold_budget_valid(has_cold: bool, encoded_len: usize, max_bytes: usize) -> bool {
    !has_cold || encoded_len <= max_bytes
}
