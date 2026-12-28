//! Page validity independent of a particular transport, projection or token codec.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Tag for `VectorRoute` without carrying fallback diagnostics.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VectorRouteKind {
    Unknown,
    Flat,
    Fallback,
    Router,
}

/// Full recall requested as an approximate search is distinct from an explicit exact search.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: served_page
pub enum VectorMode {
    Exact,
    Approximate(u64),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct VectorReport {
    pub mode: VectorMode,
    pub route: VectorRouteKind,
    pub bound: u64,
    pub examined: u64,
    pub beyond: u64,
    pub exact: bool,
    pub after_approximate: bool,
}

/// Decision for `SpatialJoin::admits_progress` before checking cursor advancement.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SpatialProgressDecision {
    Reject,
    Done,
    ResumeRight,
    ResumeSkip,
    ResumeLeft,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: spatial_distance = RTDB.Query.Binary64.finiteNonnegative
pub open spec fn valid_distance_spec(bits: u64) -> bool {
    bits < 9218868437227405312 || bits == 9223372036854775808
}

// lean-link: spatial_distance = RTDB.Query.Binary64.vectorDomain
pub open spec fn vector_domain_spec(recall: u64, bound: u64) -> bool {
    0 < recall && recall <= 4607182418800017408
        && (bound <= 4611686018427387904 || bound == 9223372036854775808)
}

// lean-link: served_page = RTDB.Read.PageLaws.vectorMode
pub open spec fn vector_mode_spec(asked: Option<VectorMode>, served: VectorMode) -> bool {
    match asked {
        None => !(served is Exact),
        Some(mode) => mode == served,
    }
}

pub open spec fn recall_word(mode: VectorMode) -> u64 {
    match mode {
        VectorMode::Exact => 4607182418800017408u64,
        VectorMode::Approximate(bits) => bits,
    }
}

pub open spec fn admits_vector_route_spec(
    route: VectorRouteKind,
    served_exact: bool,
    recall_is_one: bool,
    observed: bool,
    follows_approximate: bool,
) -> bool {
    match route {
        VectorRouteKind::Unknown => !observed && !follows_approximate,
        VectorRouteKind::Flat => served_exact && !follows_approximate,
        VectorRouteKind::Fallback => served_exact && !recall_is_one && !follows_approximate,
        VectorRouteKind::Router => !recall_is_one,
    }
}

pub open spec fn decide_spatial_progress_spec(
    skip: u32,
    right_len: usize,
    join_left_rows: u32,
    has_prior_right: bool,
    has_pending: bool,
    has_next: bool,
    next_right_matches_pending: bool,
    next_skip: u32,
    pairs: usize,
    limit: u32,
) -> SpatialProgressDecision {
    let visited = (skip as int) + (right_len as int);
    if visited > (join_left_rows as int) || (right_len == 0usize && (skip > 0u32 || has_prior_right)) {
        SpatialProgressDecision::Reject
    } else if !has_next {
        if !has_pending { SpatialProgressDecision::Done } else { SpatialProgressDecision::Reject }
    } else if !next_right_matches_pending || next_skip >= join_left_rows {
        SpatialProgressDecision::Reject
    } else if has_pending {
        if (next_skip as int) == visited - 1int {
            SpatialProgressDecision::ResumeRight
        } else {
            SpatialProgressDecision::Reject
        }
    } else if next_skip > 0u32 {
        if (next_skip as int) == visited && (pairs as int) == (limit as int) {
            SpatialProgressDecision::ResumeSkip
        } else {
            SpatialProgressDecision::Reject
        }
    } else {
        SpatialProgressDecision::ResumeLeft
    }
}
} // verus!

/// Every sign-clear finite binary64 value and the other encoding of zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == valid_distance_spec(bits)))]
pub(super) fn valid_distance(bits: u64) -> bool {
    bits < 0x7ff0_0000_0000_0000 || bits == 0x8000_0000_0000_0000
}

/// Both requested dimensions of a nearest join and the pair budget of a spatial join are positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (1 <= requested <= cap)))]
pub(super) fn join_limit(requested: u32, cap: u32) -> bool {
    requested != 0 && requested <= cap
}

/// The served mode must match an explicit request all the way down to the requested recall.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == vector_mode_spec(asked, served),
))]
pub const fn admits_vector_mode(asked: Option<VectorMode>, served: VectorMode) -> bool {
    let served_exact_mode = matches!(served, VectorMode::Exact);
    if let Some(mode) = asked {
        match (mode, served) {
            (VectorMode::Exact, VectorMode::Exact) => true,
            (VectorMode::Approximate(wanted), VectorMode::Approximate(actual)) => wanted == actual,
            (VectorMode::Exact, VectorMode::Approximate(_)) | (VectorMode::Approximate(_), VectorMode::Exact) => false,
        }
    } else {
        !served_exact_mode
    }
}

/// Whether the vector execution route is consistent with exactness and recall target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == admits_vector_route_spec(route, served_exact, recall_is_one, observed, follows_approximate),
))]
pub const fn admits_vector_route(
    route: VectorRouteKind,
    served_exact: bool,
    recall_is_one: bool,
    observed: bool,
    follows_approximate: bool,
) -> bool {
    match route {
        VectorRouteKind::Unknown => !observed && !follows_approximate,
        VectorRouteKind::Flat => served_exact && !follows_approximate,
        VectorRouteKind::Fallback => served_exact && !recall_is_one && !follows_approximate,
        VectorRouteKind::Router => !recall_is_one,
    }
}

/// The recall projection of the binary64 domain. Zero is an admissible distance for every recall.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == vector_domain_spec(recall, 0u64)))]
pub(crate) fn valid_recall(recall: u64) -> bool {
    recall != 0 && recall <= 0x3ff0_0000_0000_0000
}

/// A declared recall must be usable in a query and a declared model must have a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((recall matches Some(bits) ==> vector_domain_spec(bits, 0u64)) && model_bytes != Some(0usize)),
))]
pub(crate) fn vector_options_valid(recall: Option<u64>, model_bytes: Option<usize>) -> bool {
    let valid = match recall {
        Some(bits) => valid_recall(bits),
        None => true,
    };
    valid && !matches!(model_bytes, Some(0))
}

/// Recall is in (0, 1]. Cosine distance is in [0, 2], including both encodings of zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == vector_domain_spec(recall, bound)))]
pub(super) fn vector_domain(recall: u64, bound: u64) -> bool {
    valid_recall(recall)
        && (bound == 0x8000_0000_0000_0000 || bound <= 0x4000_0000_0000_0000)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn consistent_report(report: VectorReport, observed: bool) -> bool {
    let recall = recall_word(report.mode);
    vector_domain_spec(recall, report.bound) && report.beyond <= report.examined
        && admits_vector_route_spec(report.route, report.exact, recall == 4607182418800017408,
            observed, report.after_approximate)
        && (recall != 4607182418800017408 || report.exact)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recall_word(mode)))]
fn mode_recall(mode: VectorMode) -> u64 {
    match mode {
        VectorMode::Exact => 0x3ff0_0000_0000_0000,
        VectorMode::Approximate(target) => target,
    }
}

/// A report with full recall needs an exact page, including for independent scorers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == consistent_report(report, observed),
))]
pub(super) fn vector_consistent(report: VectorReport, observed: bool) -> bool {
    let VectorReport { mode, route, bound, examined, beyond, exact, after_approximate } = report;
    let recall = mode_recall(mode);
    let full = recall == 0x3ff0_0000_0000_0000;
    vector_domain(recall, bound) && admits_vector_counts(examined, beyond, true)
        && admits_vector_route(route, exact, full, observed, after_approximate)
        && (!full || exact)
}

/// The inner comparison is strict because an omitted candidate at the ceiling could contribute.
/// An absent ceiling cannot justify a partial bound or any excluded candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (vector_mode_spec(asked, report.mode) && consistent_report(report, false)
        && (recall_word(report.mode) != 4607182418800017408 || !report.after_approximate)
        && (!report.exact || report.bound == 4611686018427387904 || outside == Some(true))
        && (outside is Some || report.beyond == 0)),
))]
pub(super) fn vector_answers(asked: Option<VectorMode>, report: VectorReport, outside: Option<bool>) -> bool {
    if !admits_vector_mode(asked, report.mode) || !vector_consistent(report, false) { return false; }
    let full = mode_recall(report.mode) == 0x3ff0_0000_0000_0000;
    admits_vector_exactness(
        full, report.exact, report.after_approximate, report.bound == 0x4000_0000_0000_0000,
        outside.unwrap_or(false),
    ) && admits_vector_counts(report.examined, report.beyond, outside.is_some())
}

/// Whether exactness, continuation-after-approximate, and distance bound satisfy vector admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (
        (!recall_is_one || (served_exact && !after_approximate))
        && (!served_exact || bound_is_two || bound_gt_within)
    ),
))]
// lean-link: served_page = RTDB.Read.PageLaws.vectorExactness
pub const fn admits_vector_exactness(
    recall_is_one: bool,
    served_exact: bool,
    after_approximate: bool,
    bound_is_two: bool,
    bound_gt_within: bool,
) -> bool {
    (!recall_is_one || (served_exact && !after_approximate))
        && (!served_exact || bound_is_two || bound_gt_within)
}

/// Whether vector examined/beyond counts are consistent with an optional distance ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (beyond <= examined && (has_within || beyond == 0u64)),
))]
// lean-link: served_page = RTDB.Read.PageLaws.vectorCounts
pub const fn admits_vector_counts(
    examined: u64,
    beyond: u64,
    has_within: bool,
) -> bool {
    beyond <= examined && (has_within || beyond == 0)
}

/// Whether the examined vector population covers returned hits plus beyond-ceiling rejections.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((row_count as int) + (beyond as int) <= (examined as int)),
))]
pub const fn admits_vector_served_rows(
    examined: u64,
    beyond: u64,
    row_count: u64,
) -> bool {
    beyond <= examined && row_count <= examined - beyond
}

/// Decide the structural progress step of a `SpatialJoin` page.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decide_spatial_progress_spec(
        skip, right_len, join_left_rows, has_prior_right, has_pending,
        has_next, next_right_matches_pending, next_skip, pairs, limit,
    ),
))]
pub const fn decide_spatial_progress(
    skip: u32,
    right_len: usize,
    join_left_rows: u32,
    has_prior_right: bool,
    has_pending: bool,
    has_next: bool,
    next_right_matches_pending: bool,
    next_skip: u32,
    pairs: usize,
    limit: u32,
) -> SpatialProgressDecision {
    if skip > join_left_rows || right_len > (join_left_rows - skip) as usize {
        return SpatialProgressDecision::Reject;
    }
    let visited = (skip as usize) + right_len;
    if right_len == 0 && (skip > 0 || has_prior_right) {
        return SpatialProgressDecision::Reject;
    }
    if !has_next {
        return if !has_pending {
            SpatialProgressDecision::Done
        } else {
            SpatialProgressDecision::Reject
        };
    }
    if !next_right_matches_pending || next_skip >= join_left_rows {
        return SpatialProgressDecision::Reject;
    }
    if has_pending {
        if visited > 0 && (next_skip as usize) == visited - 1 {
            SpatialProgressDecision::ResumeRight
        } else {
            SpatialProgressDecision::Reject
        }
    } else if next_skip > 0 {
        if (next_skip as usize) == visited && pairs == (limit as usize) {
            SpatialProgressDecision::ResumeSkip
        } else {
            SpatialProgressDecision::Reject
        }
    } else {
        SpatialProgressDecision::ResumeLeft
    }
}

/// Check core numeric and structural bounds of a `NearestJoin` page.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (
        exact
        && 1u32 <= limit && limit <= join_left_rows
        && 1u32 <= per && per <= nearest_per
        && radius_valid
        && left_len == right_len
    ),
))]
pub const fn admits_nearest_join_bounds(
    exact: bool,
    limit: u32,
    join_left_rows: u32,
    per: u32,
    nearest_per: u32,
    radius_valid: bool,
    left_len: usize,
    right_len: usize,
) -> bool {
    exact
        && limit >= 1 && limit <= join_left_rows
        && per >= 1 && per <= nearest_per
        && radius_valid
        && left_len == right_len
}

/// Whether a `NearestJoin` cursor carries no right-side skip or cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (skip == 0u32 && !has_right),
))]
pub const fn nearest_cursor_clean(skip: u32, has_right: bool) -> bool {
    skip == 0 && !has_right
}

/// Structural header bounds of a `FusedPage` answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (
        hits_len <= limit
        && served_len == components_len
        && truncated_len == components_len
    ),
))]
pub const fn fused_page_header_valid(
    hits_len: usize,
    limit: usize,
    served_len: usize,
    truncated_len: usize,
    components_len: usize,
) -> bool {
    hits_len <= limit
        && served_len == components_len
        && truncated_len == components_len
}

/// Whether a component rank lies in `1..=max_hits` and within the examined vector population.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (
        1u32 <= rank && rank <= max_hits
        && (!has_served || (beyond <= examined && (rank as u64) <= examined - beyond))
    ),
))]
pub const fn fused_rank_in_window(
    rank: u32,
    max_hits: u32,
    examined: u64,
    beyond: u64,
    has_served: bool,
) -> bool {
    rank >= 1
        && rank <= max_hits
        && (!has_served || (beyond <= examined && (rank as u64) <= examined - beyond))
}

/// Structural bounds of a `SpatialJoin` page before per-probe ranking checks.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (
        1u32 <= limit && limit <= max_answer_rows
        && !left_has_resume
        && left_len == right_len
        && (right_len as int) <= (join_left_rows as int)
        && (pairs as int) <= (limit as int)
        && ((pairs as int) < (limit as int) || last_right_non_empty)
    ),
))]
pub const fn spatial_join_page_bounds(
    limit: u32,
    max_answer_rows: u32,
    left_has_resume: bool,
    left_len: usize,
    right_len: usize,
    join_left_rows: u32,
    pairs: usize,
    last_right_non_empty: bool,
) -> bool {
    limit >= 1
        && limit <= max_answer_rows
        && !left_has_resume
        && left_len == right_len
        && right_len <= join_left_rows as usize
        && pairs <= limit as usize
        && (pairs < limit as usize || last_right_non_empty)
}
