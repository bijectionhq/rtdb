//! Pure verified decision steps for `recorded_answer.rs`.
//!
//! Covers series-replay distance bounds, count-erasure reuse, ranked/spatial
//! capture filtering, fused page-input pairing validation, membership interval
//! overlap, live-min contribution filtering, row-visibility gating, spatial
//! replay candidate gating, place-set dependency admission, and body-encoding
//! tag selection.
//!
//! `verification/verus/w9_typed_mem_steps` mounts this file and `rust/crates/typed` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Tag selecting the outer body envelope written by `RecordedAnswer::record_parts`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BodyTagKind {
    Ordinary,
    AggregatePage,
    LiveAggregate,
}

/// Checks whether a series replay at `through` lies within `window` commits of `basis_pos`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (through >= basis_pos && (through - basis_pos) <= window),
))]
pub fn admits_series_replay_distance(through: u64, basis_pos: u64, window: u64) -> bool {
    through >= basis_pos && through - basis_pos <= window
}

/// Checks whether `RecordedAnswer::record` can reuse the pre-filter version set of an index-only count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            is_count_shape
            && has_closed_places
            && !is_retention_hold
            && staged_empty
            && section_after_none
            && has_row_erasure
        ),
))]
pub fn can_reuse_count_erasure(
    is_count_shape: bool,
    has_closed_places: bool,
    is_retention_hold: bool,
    staged_empty: bool,
    section_after_none: bool,
    has_row_erasure: bool,
) -> bool {
    is_count_shape
        && has_closed_places
        && !is_retention_hold
        && staged_empty
        && section_after_none
        && has_row_erasure
}

/// A ranked or fused observation requires a derived footprint, including on valid-time tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_ranked_or_fuse && is_place_selection),
))]
pub fn ranked_capture_refused(is_ranked_or_fuse: bool, is_place_selection: bool) -> bool {
    is_ranked_or_fuse && is_place_selection
}

/// Checks whether any component of a fused query slot pairing failed validation in `ReadResult::record_pages`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (slot_mismatch || windows_mismatch || footprints_mismatch || any_footprint_mismatch),
))]
pub fn fuse_pairing_slot_mismatch(
    slot_mismatch: bool,
    windows_mismatch: bool,
    footprints_mismatch: bool,
    any_footprint_mismatch: bool,
) -> bool {
    slot_mismatch || windows_mismatch || footprints_mismatch || any_footprint_mismatch
}

/// Checks whether a registry row's valid-time interval overlaps an optional membership window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match window {
            None => true,
            Some((w_from, w_to)) => row_from < w_to && match row_to {
                Some(end) => end > w_from,
                None => true,
            },
        },
))]
pub fn membership_window_overlaps(
    row_from: i64,
    row_to: Option<i64>,
    window: Option<(i64, i64)>,
) -> bool {
    match window {
        None => true,
        Some((w_from, w_to)) => {
            row_from < w_to
                && match row_to {
                    Some(end) => end > w_from,
                    None => true,
                }
        }
    }
}

/// Checks whether a row contributes to a `Shape::LiveMin` erasure footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid_admits && live_at_cut && pred_matches && access_admits && min_contributes),
))]
pub fn live_min_row_contributes(
    valid_admits: bool,
    live_at_cut: bool,
    pred_matches: bool,
    access_admits: bool,
    min_contributes: bool,
) -> bool {
    valid_admits && live_at_cut && pred_matches && access_admits && min_contributes
}

/// Checks whether a spatial replay candidate row passes cursor, valid-time, and staged-edit gates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (resumes && valid_admits && !staged_edits),
))]
pub fn spatial_replay_row_admitted(
    resumes: bool,
    valid_admits: bool,
    staged_edits: bool,
) -> bool {
    resumes && valid_admits && !staged_edits
}

/// Checks that a `Filter::PlaceSet` dependency names exactly one place family.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_place_set_filter || families_len == 1usize),
))]
pub fn admits_place_set_dependency(is_place_set_filter: bool, families_len: usize) -> bool {
    !is_place_set_filter || families_len == 1
}

/// Selects the body tag envelope for a recorded answer based on its aggregate/summary kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AggregatePage <==> aggregate_page,
        out is LiveAggregate <==> (!aggregate_page && has_live_summary),
        out is Ordinary <==> (!aggregate_page && !has_live_summary),
))]
pub fn recorded_body_tag_kind(aggregate_page: bool, has_live_summary: bool) -> BodyTagKind {
    if aggregate_page {
        BodyTagKind::AggregatePage
    } else if has_live_summary {
        BodyTagKind::LiveAggregate
    } else {
        BodyTagKind::Ordinary
    }
}

/// Checks whether a live witness must raise its footprint `live_at` clock above the cut time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> instant > cut,
))]
pub fn should_update_live_at(instant: i64, cut: i64) -> bool {
    instant > cut
}

/// Checks whether a row is visible during `RecordedAnswer::agrees` replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((reads_expiry || live_at_time) && access_admits),
))]
pub fn agrees_row_visible(
    reads_expiry: bool,
    live_at_time: bool,
    access_admits: bool,
) -> bool {
    (reads_expiry || live_at_time) && access_admits
}

/// Checks whether a series observation agrees with its recorded digest and time window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_instant_series && digest_matches && holds_at_time),
))]
pub fn agrees_series_matches(
    is_instant_series: bool,
    digest_matches: bool,
    holds_at_time: bool,
) -> bool {
    is_instant_series && digest_matches && holds_at_time
}

/// Checks whether an observation counts ordered candidates before residual filtering.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_ordered_page || is_spatial),
))]
pub fn reads_ordered_candidates_check(
    is_ordered_page: bool,
    is_spatial: bool,
) -> bool {
    is_ordered_page || is_spatial
}

/// Checks whether an `AnswerErasure` intersects closed units or hidden versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (any_unit_closed || any_version_hidden),
))]
pub fn erasure_intersects_check(any_unit_closed: bool, any_version_hidden: bool) -> bool {
    any_unit_closed || any_version_hidden
}

/// Checks whether a captured observation has the same witness, query, and digest as a count replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_witness && same_query && same_digest),
))]
pub fn same_count_selection_check(
    same_witness: bool,
    same_query: bool,
    same_digest: bool,
) -> bool {
    same_witness && same_query && same_digest
}

/// Visible answers need a table scan unless their rows already supplied erasure evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (hidden || captured_rows)))]
pub(super) fn needs_table_erasure(hidden: bool, captured_rows: bool) -> bool {
    !hidden && !captured_rows
}
