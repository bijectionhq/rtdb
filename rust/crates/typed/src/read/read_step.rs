//! Pure typed-read admission, paging, cursor, costed-seek and membership decisions.
//!
//! Verified in the `typed_engine_steps` Verus area.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Coarse severity of a staged index failure.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FailureSeverity {
    None,
    Waits,
    Final,
}

/// Choice reason derived from a costed seek winner's count and candidate count.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SeekOutcomeKind {
    CompleteZero,
    LeastCost,
    StaticOrder,
    Unrepresentable,
}

/// Action after evaluating one right-side spatial join probe.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinProbeStep {
    StopDense,
    StopExhausted,
    Continue,
}

/// Where a spatial join cursor resumes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinResumeMode {
    WithinLeftPage(usize),
    AfterLeftPage,
}

/// Validity of a membership table's temporal and expiry declarations.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MembershipTableCheck {
    Valid,
    HasExpiry,
    NoValidTime,
    EmptyWindow,
}

/// Whether `Describe` queries are admitted under the caller's visibility scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_describe || is_unrestricted),
))]
pub fn admits_describe_scope(has_describe: bool, is_unrestricted: bool) -> bool {
    !has_describe || is_unrestricted
}

/// Whether a `max_page_bytes` cap is positive (or unbounded).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match max_page_bytes { Some(cap) => cap > 0, None => true },
))]
pub fn admits_page_byte_cap(max_page_bytes: Option<u64>) -> bool {
    match max_page_bytes {
        Some(cap) => cap > 0,
        None => true,
    }
}

/// Whether a query requiring an ordered operator has one selected.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!needs_ordered || is_ordered),
))]
pub fn admits_ordered_operator(needs_ordered: bool, is_ordered: bool) -> bool {
    !needs_ordered || is_ordered
}

/// Whether a row query may resolve canonical `(place, id)` point keys on a placed table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (placed && !is_retention_hold && has_closed_places && is_row_shape),
))]
// lean-link: served_page = RTDB.Read.PageLaws.pointEligible
pub fn admits_point_key_query(
    placed: bool,
    is_retention_hold: bool,
    has_closed_places: bool,
    is_row_shape: bool,
) -> bool {
    placed && !is_retention_hold && has_closed_places && is_row_shape
}

/// A point set suffices on its own. Otherwise the first place must have a narrower window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (points || narrowed == Some(true)),
))]
// lean-link: served_page = RTDB.Read.PageLaws.restrictedPrimary
pub fn restricts_primary(points: bool, narrowed: Option<bool>) -> bool {
    points || matches!(narrowed, Some(true))
}

/// Whether a binding-candidate page request satisfies its system-table and single-place preconditions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_binding_table && !valid_time && places_len == 1 && families_empty),
))]
pub fn admits_binding_candidate_query(
    is_binding_table: bool,
    valid_time: bool,
    places_len: usize,
    families_empty: bool,
) -> bool {
    is_binding_table && !valid_time && places_len == 1 && families_empty
}

/// Whether `next` replaces `held` as the reported stage failure: a `Final` failure beats `Waits`,
/// and anything beats `None`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held is None || (held is Waits && next is Final)),
))]
pub fn stage_failure_replaces(held: FailureSeverity, next: FailureSeverity) -> bool {
    matches!(held, FailureSeverity::None)
        || (matches!(held, FailureSeverity::Waits) && matches!(next, FailureSeverity::Final))
}

/// Whether an ordered candidate executes directly instead of opening a speculative window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (width > max_prefixes),
))]
pub fn opens_candidate_directly(width: usize, max_prefixes: usize) -> bool {
    width > max_prefixes
}

/// Classifies the final choice of a costed seek from the winner's count and number of costed candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        count == Some(0u64) ==> out is CompleteZero,
        count matches Some(c) && c > 0 && costed > 1 ==> out is LeastCost,
        count matches Some(c) && c > 0 && costed <= 1 ==> out is StaticOrder,
        count is None ==> out is Unrepresentable,
))]
pub fn seek_outcome_kind(count: Option<u64>, costed: usize) -> SeekOutcomeKind {
    match count {
        Some(0) => SeekOutcomeKind::CompleteZero,
        Some(_) if costed > 1 => SeekOutcomeKind::LeastCost,
        Some(_) => SeekOutcomeKind::StaticOrder,
        None => SeekOutcomeKind::Unrepresentable,
    }
}

/// Whether the costed-seek loop stops early after replacing the incumbent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count is None || count == Some(0u64)),
))]
pub fn seek_stops_early(count: Option<u64>) -> bool {
    matches!(count, None | Some(0))
}

/// Whether a spatial or vector ranked page may emit scope-safe `RankedPageMeta`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (unrestricted && no_visibility && !valid_time && !expires && staged_empty && !has_membership),
))]
pub fn ranked_meta_admitted(
    unrestricted: bool,
    no_visibility: bool,
    valid_time: bool,
    expires: bool,
    staged_empty: bool,
    has_membership: bool,
) -> bool {
    unrestricted && no_visibility && !valid_time && !expires && staged_empty && !has_membership
}

/// Whether a text ranked page may emit scope-safe `RankedPageMeta`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (base_admitted && all_access && !has_patterns),
))]
pub fn text_meta_admitted(base_admitted: bool, all_access: bool, has_patterns: bool) -> bool {
    base_admitted && all_access && !has_patterns
}

/// Whether a spatial join continuation cursor points within the left page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((skip == 0 && !has_right) || skip < total),
))]
pub fn join_cursor_in_bounds(skip: usize, has_right: bool, total: usize) -> bool {
    (skip == 0 && !has_right) || skip < total
}

/// Next loop action after evaluating one right probe of a spatial join.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_dense ==> out is StopDense,
        !has_dense && remaining == 0 ==> out is StopExhausted,
        !has_dense && remaining > 0 ==> out is Continue,
))]
pub fn join_probe_step(has_dense: bool, remaining: usize) -> JoinProbeStep {
    if has_dense {
        JoinProbeStep::StopDense
    } else if remaining == 0 {
        JoinProbeStep::StopExhausted
    } else {
        JoinProbeStep::Continue
    }
}

/// Determines whether a spatial join resumes inside the current left page or after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stopped_next matches Some(next) ==> (next < total ==> out == JoinResumeMode::WithinLeftPage(next)),
        !(stopped_next matches Some(next) && next < total) ==> out is AfterLeftPage,
))]
pub fn join_resume_mode(stopped_next: Option<usize>, total: usize) -> JoinResumeMode {
    match stopped_next {
        Some(next) if next < total => JoinResumeMode::WithinLeftPage(next),
        _ => JoinResumeMode::AfterLeftPage,
    }
}

/// Validates expiry and valid-time properties of a membership registry table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        expires ==> out is HasExpiry,
        !expires && !valid_time && has_non_all_valid ==> out is NoValidTime,
        !expires && !(!valid_time && has_non_all_valid) && empty_window ==> out is EmptyWindow,
        !expires && !(!valid_time && has_non_all_valid) && !empty_window ==> out is Valid,
))]
pub fn check_membership_table(
    expires: bool,
    valid_time: bool,
    has_non_all_valid: bool,
    empty_window: bool,
) -> MembershipTableCheck {
    if expires {
        MembershipTableCheck::HasExpiry
    } else if !valid_time && has_non_all_valid {
        MembershipTableCheck::NoValidTime
    } else if empty_window {
        MembershipTableCheck::EmptyWindow
    } else {
        MembershipTableCheck::Valid
    }
}

/// Bounded work allowance for a binding-candidate page: `min(requested, max_work)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= max_work,
        out <= requested as usize,
        (requested as usize) <= max_work ==> out == requested as usize,
        (requested as usize) > max_work ==> out == max_work,
))]
pub fn bounded_subject_work(requested: u32, max_work: usize) -> usize {
    let req = requested as usize;
    if req <= max_work { req } else { max_work }
}

/// Whether a `ReadBinding` coverage window collapses to the unbounded full cell range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (windows_empty || contains_all),
))]
pub fn coverage_is_unbounded(windows_empty: bool, contains_all: bool) -> bool {
    windows_empty || contains_all
}

/// Whether a batch of aggregate candidates flushes before pushing another large candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next_bytes > byte_limit && !batch_empty),
))]
pub fn aggregate_batch_splits(next_bytes: usize, byte_limit: usize, batch_empty: bool) -> bool {
    next_bytes > byte_limit && !batch_empty
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_restricted_primary_plan_needs_points_or_a_narrower_window() {
        assert!(admits_point_key_query(true, false, true, true));
        assert!(!admits_point_key_query(false, false, true, true));
        assert!(!admits_point_key_query(true, true, true, true));
        assert!(!admits_point_key_query(true, false, false, true));
        assert!(!admits_point_key_query(true, false, true, false));
        assert!(restricts_primary(true, None));
        assert!(restricts_primary(false, Some(true)));
        assert!(!restricts_primary(false, Some(false)));
        assert!(!restricts_primary(false, None));
    }
}
