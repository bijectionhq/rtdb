//! Pure verified wire-codec validation and state-decision steps carved from `adapter-api/src/typed.rs`.
//!
//! Covers index-staging admission, stage failure shapes, index-option consistency, union selector
//! classification, query/overlay limits, staged overlay mutual exclusion, describe/fuse/spatial
//! query validation, ranked/section cursor validation, change projection rules, and guard recipe
//! consistency.
//!
//! `verification/verus/w7_db_cell_sql_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Decoded shape of a described stage's optional stall code and failed row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StageFailureShape {
    None,
    Waits,
    Final,
    InvalidRowWithoutCode,
}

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

/// Mutual-exclusion classification of a wire `Staged` overlay.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StagedOverlayKind {
    InstantSeries,
    ArrowIpc,
    ProtoRows,
    ConflictSeries,
    ConflictArrow,
}

/// Classification of a decoded `ChangeProjection` wire specification.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ChangeProjectionKind {
    Full,
    Ids,
    Columns,
    Invalid,
}

/// Classifies the `(stall_code, stall_row)` pair of a described staged index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (!has_code && !has_row),
        out is Waits <==> (has_code && !has_row),
        out is Final <==> (has_code && has_row),
        out is InvalidRowWithoutCode <==> (!has_code && has_row),
))]
pub fn stage_failure_shape(has_code: bool, has_row: bool) -> StageFailureShape {
    match (has_code, has_row) {
        (false, false) => StageFailureShape::None,
        (true, false) => StageFailureShape::Waits,
        (true, true) => StageFailureShape::Final,
        (false, true) => StageFailureShape::InvalidRowWithoutCode,
    }
}

/// Whether a decoded collection contains no duplicate entries (`unique_len == raw_len`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (unique_len == raw_len),
))]
pub fn decoded_entries_unique(unique_len: usize, raw_len: usize) -> bool {
    unique_len == raw_len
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

/// An interval set supplies every bound. Its shared scan cannot also select a group or a range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (group_len == 0 && !ordered),
))]
pub(crate) fn interval_scan_step(group_len: usize, ordered: bool) -> bool {
    group_len == 0 && !ordered
}

/// Whether an `IndexScan` membership wire message illegally specifies both a group and an ordered selector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_ordered_selector && !group_empty),
))]
pub fn membership_group_conflicts_ordered(has_ordered_selector: bool, group_empty: bool) -> bool {
    has_ordered_selector && !group_empty
}

/// Whether a read request's query count fits within `max_queries`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (count <= max_queries),
))]
pub fn queries_within_limit(count: usize, max_queries: usize) -> bool {
    count <= max_queries
}

/// Whether staged overlay edits and encoded bytes both fit within their read caps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (edits <= max_edits && bytes <= max_bytes),
))]
pub fn staged_budget_within_limits(
    edits: usize,
    max_edits: usize,
    bytes: usize,
    max_bytes: usize,
) -> bool {
    edits <= max_edits && bytes <= max_bytes
}

/// Classifies a wire `Staged` overlay while enforcing mutual exclusion across series, Arrow IPC, and protobuf rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ConflictSeries <==> (has_series && (has_arrow_ipc || has_proto_rows)),
        out is InstantSeries <==> (has_series && !has_arrow_ipc && !has_proto_rows),
        out is ConflictArrow <==> (!has_series && has_arrow_ipc && has_proto_rows),
        out is ArrowIpc <==> (!has_series && has_arrow_ipc && !has_proto_rows),
        out is ProtoRows <==> (!has_series && !has_arrow_ipc),
))]
pub fn staged_overlay_kind(
    has_series: bool,
    has_arrow_ipc: bool,
    has_proto_rows: bool,
) -> StagedOverlayKind {
    if has_series {
        if has_arrow_ipc || has_proto_rows {
            StagedOverlayKind::ConflictSeries
        } else {
            StagedOverlayKind::InstantSeries
        }
    } else if has_arrow_ipc {
        if has_proto_rows {
            StagedOverlayKind::ConflictArrow
        } else {
            StagedOverlayKind::ArrowIpc
        }
    } else {
        StagedOverlayKind::ProtoRows
    }
}

/// Whether a `Describe` query carries no outer predicate, staged overlay, or section cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_predicate && !has_staged && !has_section_after),
))]
pub fn describe_query_shape_valid(
    has_predicate: bool,
    has_staged: bool,
    has_section_after: bool,
) -> bool {
    !has_predicate && !has_staged && !has_section_after
}

/// Whether a `Fuse` query leaves outer selection unset and names `2..=max_components` components.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_predicate && !has_staged && !has_section_after && 2 <= component_count && component_count <= max_components),
))]
pub fn fuse_query_shape_valid(
    has_predicate: bool,
    has_staged: bool,
    has_section_after: bool,
    component_count: usize,
    max_components: usize,
) -> bool {
    !has_predicate && !has_staged && !has_section_after && component_count >= 2 && component_count <= max_components
}

/// Whether a fusion component's inner rank probe leaves `after`, `project`, and `limit` unset.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (after_none && project_none && limit == 0),
))]
pub fn fuse_probe_shape_valid(after_none: bool, project_none: bool, limit: u64) -> bool {
    after_none && project_none && limit == 0
}

/// Whether a spatial WKB geometry payload fits within `max_wkb_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (len <= max_wkb_bytes),
))]
pub fn wkb_within_limit(len: usize, max_wkb_bytes: usize) -> bool {
    len <= max_wkb_bytes
}

/// Whether a query's optional `section_after` cursor is compatible with the query shape.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_section_after || supported),
))]
pub fn section_cursor_allowed(has_section_after: bool, supported: bool) -> bool {
    !has_section_after || supported
}

/// The one position a query asks to continue, before decoding its cut.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CursorSource<R, J, S> {
    Start,
    Ranked(R),
    Joined(J),
    Section(S),
    Invalid,
}

/// A section position needs a section-paged shape. Two positions never cancel or override each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Start <==> (ranked is None && joined is None && section is None),
    out is Ranked <==> (ranked is Some && joined is None && section is None),
    out is Joined <==> (ranked is None && joined is Some && section is None),
    out is Section <==> (ranked is None && joined is None && section is Some && paged),
    out matches CursorSource::Ranked(r) ==> ranked == Some(r),
    out matches CursorSource::Joined(j) ==> joined == Some(j),
    out matches CursorSource::Section(s) ==> section == Some(s),
))]
pub(crate) fn cursor_source<R, J, S>(
    ranked: Option<R>, joined: Option<J>, section: Option<S>, paged: bool,
) -> CursorSource<R, J, S> {
    match (ranked, joined, section) {
        (None, None, None) => CursorSource::Start,
        (Some(r), None, None) => CursorSource::Ranked(r),
        (None, Some(j), None) => CursorSource::Joined(j),
        (None, None, Some(s)) if paged => CursorSource::Section(s),
        _ => CursorSource::Invalid,
    }
}

/// Zero is a position, so every coordinate must be present even when it is zero.
/// Carry the score unchanged for the separate finiteness and bounds check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (score is Some && cell is Some && ordinal is Some && valid_from is Some),
    out matches Some(p) ==> (Some(p.0) == score && Some(p.1) == cell
        && Some(p.2) == ordinal && Some(p.3) == valid_from),
))]
pub(crate) fn ranked_coordinates<S>(
    score: Option<S>, cell: Option<u64>, ordinal: Option<u64>, valid_from: Option<i64>,
) -> Option<(S, u64, u64, i64)> {
    Some((score?, cell?, ordinal?, valid_from?))
}

/// Whether a ranked cursor's score and `(id, place)` key lengths satisfy protocol bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            score_finite
            && score_non_negative
            && 1 <= id_len && id_len <= max_key_bytes
            && 1 <= place_len && place_len <= max_key_bytes
        ),
))]
pub fn ranked_cursor_bounds_valid(
    score_finite: bool,
    score_non_negative: bool,
    id_len: usize,
    place_len: usize,
    max_key_bytes: usize,
) -> bool {
    score_finite
        && score_non_negative
        && id_len >= 1
        && id_len <= max_key_bytes
        && place_len >= 1
        && place_len <= max_key_bytes
}

/// Classifies a wire `Selection`'s change projection (`ids_only` vs sorted valid `columns`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Full <==> (!ids_only && !has_columns),
        out is Ids <==> (ids_only && !has_columns),
        out is Columns <==> (!ids_only && has_columns && columns_sorted_and_valid),
        out is Invalid <==> (
            (ids_only && has_columns)
            || (!ids_only && has_columns && !columns_sorted_and_valid)
        ),
))]
pub fn change_projection_kind(
    ids_only: bool,
    has_columns: bool,
    columns_sorted_and_valid: bool,
) -> ChangeProjectionKind {
    match (ids_only, has_columns) {
        (false, false) => ChangeProjectionKind::Full,
        (true, false) => ChangeProjectionKind::Ids,
        (false, true) if columns_sorted_and_valid => ChangeProjectionKind::Columns,
        _ => ChangeProjectionKind::Invalid,
    }
}

/// The relation tag must use its canonical decimal spelling and name an origin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (canonical && origin_bytes > 0),
))]
pub(crate) fn spatial_origin(canonical: bool, origin_bytes: usize) -> bool {
    origin_bytes != 0 && canonical
}
