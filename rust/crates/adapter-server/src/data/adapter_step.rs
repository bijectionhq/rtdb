//! Pure read admission, witness-sealing, fuse-record, submit-work, and cut-refusal decisions
//! for `adapter-server/src/data/adapter.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadCutRefusalKind {
    CertificateRequired,
    SealUnavailable,
    CutRetired,
    CutUnsealable,
    Other,
}

/// Whether a read that records an all-place series is admissible (needs writer epoch, catalog attachment, non-speculative).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!records_all_place || (has_writer_epoch && has_catalog && !is_speculative)),
))]
pub fn all_place_series_admitted(
    records_all_place: bool,
    has_writer_epoch: bool,
    has_catalog: bool,
    is_speculative: bool,
) -> bool {
    !records_all_place || (has_writer_epoch && has_catalog && !is_speculative)
}

/// Whether a cut retirement/undo error maps to `InvalidReadWitness` for a count-contributor redemption.
#[cfg_attr(verus_keep_ghost, verus_spec(invalid_witness =>
    ensures
        invalid_witness == (redeems_count && (cut_retired || cut_undone)),
))]
pub fn count_redemption_invalid_witness(
    redeems_count: bool,
    cut_retired: bool,
    cut_undone: bool,
) -> bool {
    redeems_count && (cut_retired || cut_undone)
}

/// Whether a read collects per-answer witness tokens.
#[cfg_attr(verus_keep_ghost, verus_spec(collect =>
    ensures
        collect == (!unwitnessed && !redeems_count && (local_sections || !is_speculative)),
))]
pub fn should_collect_read_witnesses(
    unwitnessed: bool,
    redeems_count: bool,
    local_sections: bool,
    is_speculative: bool,
) -> bool {
    !unwitnessed && !redeems_count && (local_sections || !is_speculative)
}

/// Whether a complete-aggregate query has a valid witness carrier (local, indexed members, exact destinations, or placed summary).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!complete || local_sections || indexed_members || exact_dest || placed_summary),
))]
pub fn complete_aggregate_witness_admitted(
    complete: bool,
    local_sections: bool,
    indexed_members: bool,
    exact_dest: bool,
    placed_summary: bool,
) -> bool {
    !complete || local_sections || indexed_members || exact_dest || placed_summary
}

/// Whether an unoccupied empty-range answer must be refused for missing its witness.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (is_unoccupied_empty_range && !has_witness),
))]
pub fn empty_range_witness_refused(is_unoccupied_empty_range: bool, has_witness: bool) -> bool {
    is_unoccupied_empty_range && !has_witness
}

/// Whether a speculative read must be refused because an answer returned a retained continuation cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (is_speculative && has_retained_cursor),
))]
pub fn speculative_cursor_refused(is_speculative: bool, has_retained_cursor: bool) -> bool {
    is_speculative && has_retained_cursor
}

/// Whether post-confirmation verification must refuse an answer whose membership footprint has neither witness nor recorded handle.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (!redeems_count && !has_witness && recorded_empty && has_memberships),
))]
pub fn post_confirm_witness_missing(
    redeems_count: bool,
    has_witness: bool,
    recorded_empty: bool,
    has_memberships: bool,
) -> bool {
    !redeems_count && !has_witness && recorded_empty && has_memberships
}

/// Classifies a cut-related read anomaly in strict priority order.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        needs_cert ==> (kind is CertificateRequired),
        (!needs_cert && seal_unavail && has_seal_pos) ==> (kind is SealUnavailable),
        (!needs_cert && !(seal_unavail && has_seal_pos) && cut_retired) ==> (kind is CutRetired),
        (!needs_cert && !(seal_unavail && has_seal_pos) && !cut_retired && cut_unsealable) ==> (kind is CutUnsealable),
        (!needs_cert && !(seal_unavail && has_seal_pos) && !cut_retired && !cut_unsealable) ==> (kind is Other),
))]
pub fn read_cut_refusal_kind(
    needs_cert: bool,
    seal_unavail: bool,
    has_seal_pos: bool,
    cut_retired: bool,
    cut_unsealable: bool,
) -> ReadCutRefusalKind {
    if needs_cert {
        ReadCutRefusalKind::CertificateRequired
    } else if seal_unavail && has_seal_pos {
        ReadCutRefusalKind::SealUnavailable
    } else if cut_retired {
        ReadCutRefusalKind::CutRetired
    } else if cut_unsealable {
        ReadCutRefusalKind::CutUnsealable
    } else {
        ReadCutRefusalKind::Other
    }
}
