//! Pure verified wire-codec validation and state-decision steps carved from `adapter-api/src/typed.rs`.
//!
//! Covers index-staging admission, stage failure shapes, index-option consistency, union selector
//! classification, single-place reads, query/overlay limits, staged overlay mutual exclusion, describe/fuse/spatial
//! query validation, ranked/section cursor validation, change projection rules, and guard recipe
//! consistency.
//!
//! `verification/verus/w7_db_cell_sql_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ReaderScope<'a> {
    Unrestricted,
    PublicOnly,
    Scoped(usize, Option<&'a [u8]>),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PlaceAccess<'a> {
    All,
    Refuse,
    Only(&'a [u8]),
}

/// A restricted read must be checked against its sole nonempty label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is All <==> scope is Unrestricted,
    out is Only <==> (scope matches ReaderScope::Scoped(n, Some(label)) && n == 1 && label@.len() > 0),
    out matches PlaceAccess::Only(place) ==> (scope matches ReaderScope::Scoped(_, Some(label)) && place@ == label@),
))]
pub(crate) fn place_access(scope: ReaderScope<'_>) -> PlaceAccess<'_> {
    match scope {
        ReaderScope::Unrestricted => PlaceAccess::All,
        ReaderScope::Scoped(1, Some(label)) if !label.is_empty() => PlaceAccess::Only(label),
        ReaderScope::Scoped(_, _) | ReaderScope::PublicOnly => PlaceAccess::Refuse,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PlaceShape {
    Rows,
    Summary,
    Ranked,
    MultipleSources,
    Database,
    Redemption,
    Missing,
}

/// Pass on the original predicate only when it governs the whole query.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !staged && (shape is Rows || shape is Summary || shape is Ranked) { predicate } else { None },
))]
pub(crate) fn place_query<P>(shape: PlaceShape, staged: bool, predicate: Option<P>) -> Option<P> {
    if staged { return None; }
    match shape {
        PlaceShape::Rows | PlaceShape::Summary | PlaceShape::Ranked => predicate,
        PlaceShape::MultipleSources | PlaceShape::Database | PlaceShape::Redemption | PlaceShape::Missing => None,
    }
}

/// The first place must also be the last, and no family may extend the selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (places == 1 && families == 0 && (first matches Some(label) && label@ == place@)),
))]
pub(crate) fn place_predicate(place: &[u8], places: usize, first: Option<&[u8]>, families: usize) -> bool {
    if places != 1 || families != 0 { return false; }
    let Some(label) = first else { return false; };
    let same = label == place;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(label@ =~= place@); } }
    same
}

/// The request fields that can widen a read beyond the caller's single place.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PlaceRead {
    pub(crate) cut_evidence: bool,
    pub(crate) work: bool,
    pub(crate) record: bool,
    pub(crate) versions: bool,
    pub(crate) signed_cut: bool,
    pub(crate) unwitnessed: bool,
    pub(crate) speculative: bool,
    pub(crate) join: bool,
    pub(crate) lookup: bool,
    pub(crate) queries: usize,
}

/// Only a nonempty batch of unwitnessed queries can be confined to a place by its predicates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (read.queries > 0 && read.unwitnessed && !read.lookup && !read.join && !read.speculative
        && !read.cut_evidence && !read.signed_cut && !read.work && !read.record && !read.versions),
))]
pub(crate) fn place_read(read: PlaceRead) -> bool {
    let database = read.cut_evidence || read.work || read.record || read.versions || read.signed_cut;
    read.unwitnessed && !database && !read.speculative && !read.join && !read.lookup && read.queries != 0
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PlaceOperand {
    Row,
    Field(Option<u8>),
    Units,
    Registry,
}

/// Units and registry selections reach across places. A field spelling cannot stand for a system column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (operand is Row || (operand matches PlaceOperand::Field(first) && first != Some(b'_'))),
))]
pub(crate) fn place_operand(operand: PlaceOperand) -> bool {
    match operand {
        PlaceOperand::Row => true,
        PlaceOperand::Field(first) => !matches!(first, Some(b'_')),
        PlaceOperand::Units | PlaceOperand::Registry => false,
    }
}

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

/// Classification of one place-set union selector wire message.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnionSelectorKind {
    ExactDestination,
    Indexed,
    IndexedIntervals,
    Invalid,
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

/// Classifies a wire `PlaceSetUnion` selector into its valid kind or `Invalid`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ExactDestination <==> (has_exact && !has_membership && !has_interval_set && family_empty),
        out is Indexed <==> (!has_exact && has_membership && !has_interval_set && !family_empty && residual_none),
        out is IndexedIntervals <==> (
            !has_exact && has_membership && has_interval_set && family_empty
            && residual_none && ordered_selector_none && group_empty
        ),
        out is Invalid <==> (
            !(has_exact && !has_membership && !has_interval_set && family_empty)
            && !(!has_exact && has_membership && !has_interval_set && !family_empty && residual_none)
            && !(!has_exact && has_membership && has_interval_set && family_empty
                && residual_none && ordered_selector_none && group_empty)
        ),
))]
pub fn union_selector_kind(
    has_exact: bool,
    has_membership: bool,
    has_interval_set: bool,
    family_empty: bool,
    residual_none: bool,
    ordered_selector_none: bool,
    group_empty: bool,
) -> UnionSelectorKind {
    if has_exact && !has_membership && !has_interval_set && family_empty {
        UnionSelectorKind::ExactDestination
    } else if !has_exact && has_membership && !has_interval_set && !family_empty && residual_none {
        UnionSelectorKind::Indexed
    } else if !has_exact && has_membership && has_interval_set && family_empty
        && residual_none && ordered_selector_none && group_empty
    {
        UnionSelectorKind::IndexedIntervals
    } else {
        UnionSelectorKind::Invalid
    }
}

/// Whether a `PlaceSet` membership wire message illegally specifies both a group and an ordered selector.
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

/// Whether a guard's optional replay recipe is permitted (non-empty only on `Guard::Answer`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (recipe_empty || is_answer_guard),
))]
pub fn guard_recipe_consistent(recipe_empty: bool, is_answer_guard: bool) -> bool {
    recipe_empty || is_answer_guard
}
