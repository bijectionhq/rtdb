//! Pure S3 request/response validation, pagination, upload settlement, and erasure decisions
//! for `s3/src/blob_store.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/s3` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadRangeAction {
    Full,
    Empty,
    Bounded,
    Invalid,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SdkErrorAction {
    PermissionDenied,
    IoLaneFull,
    MissingObject,
    InvalidRange,
    Remote,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VersionPageTail {
    End,
    More,
    Invalid,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ChildPaginationStep {
    End,
    MoreConsistent,
    MoreInconsistent,
    Unknown,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EndedUploadVerdict {
    AbsentChanged,
    Mismatch,
    ContentAndOpMatch,
    ContentOnlyMatch,
    ContentMismatch,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EraseDeleteAction {
    IgnoreMissing,
    RecordHold,
    Fail,
}

/// Whether a physical S3 key length fits within S3's 1024-byte key ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len <= 1024),
))]
pub fn physical_key_len_valid(len: usize) -> bool {
    len <= 1024
}

/// Classifies an optional byte range for an S3 object read.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        !has_range ==> (action is Full),
        (has_range && start > end) ==> (action is Invalid),
        (has_range && start == end) ==> (action is Empty),
        (has_range && start < end) ==> (action is Bounded),
))]
pub fn read_range_action(has_range: bool, start: u64, end: u64) -> ReadRangeAction {
    if !has_range {
        ReadRangeAction::Full
    } else if start > end {
        ReadRangeAction::Invalid
    } else if start == end {
        ReadRangeAction::Empty
    } else {
        ReadRangeAction::Bounded
    }
}

/// Whether an empty byte range endpoint lies within the object's size.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (end <= object_size),
))]
pub fn empty_range_fits_size(end: u64, object_size: u64) -> bool {
    end <= object_size
}

/// Whether a ranged S3 read returned the exact byte count requested by `[start, end)`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    requires
        start <= end,
    ensures
        ok == (got == end - start),
))]
pub fn range_read_len_matches(start: u64, end: u64, got: u64) -> bool {
    got == end - start
}

/// Whether a parsed custom S3 endpoint URL satisfies HTTPS-only, no-credential, no-query/fragment rules.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_https && has_host && user_empty && !has_password && !has_query && !has_fragment),
))]
pub fn endpoint_url_admitted(
    is_https: bool,
    has_host: bool,
    user_empty: bool,
    has_password: bool,
    has_query: bool,
    has_fragment: bool,
) -> bool {
    is_https && has_host && user_empty && !has_password && !has_query && !has_fragment
}

/// Classifies an S3 SDK error in strict priority order: denial before throttling, missing object, range, and remote.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        denied ==> (action is PermissionDenied),
        (!denied && is_throttled) ==> (action is IoLaneFull),
        (!denied && !is_throttled && is_missing) ==> (action is MissingObject),
        (!denied && !is_throttled && !is_missing && is_invalid_range) ==> (action is InvalidRange),
        (!denied && !is_throttled && !is_missing && !is_invalid_range) ==> (action is Remote),
))]
pub fn sdk_error_action(
    denied: bool,
    is_throttled: bool,
    is_missing: bool,
    is_invalid_range: bool,
) -> SdkErrorAction {
    if denied {
        SdkErrorAction::PermissionDenied
    } else if is_throttled {
        SdkErrorAction::IoLaneFull
    } else if is_missing {
        SdkErrorAction::MissingObject
    } else if is_invalid_range {
        SdkErrorAction::InvalidRange
    } else {
        SdkErrorAction::Remote
    }
}

/// Validates decoded `VersionMarkers` continuation fields against prefix and marker/position invariants.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (position_nonempty && prefix_matches && marker_starts_with_position && (marker_eq_position || version_nonempty)),
))]
pub fn version_marker_fields_valid(
    position_nonempty: bool,
    prefix_matches: bool,
    marker_starts_with_position: bool,
    marker_eq_position: bool,
    version_nonempty: bool,
) -> bool {
    position_nonempty && prefix_matches && marker_starts_with_position && (marker_eq_position || version_nonempty)
}

/// Whether a listed `(name, version)` strictly advances past a prior version marker.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (name_gt_position || (name_eq_position && prev_has_version && curr_has_version && version_differs)),
))]
pub fn version_marker_precedes(
    name_gt_position: bool,
    name_eq_position: bool,
    prev_has_version: bool,
    curr_has_version: bool,
    version_differs: bool,
) -> bool {
    name_gt_position || (name_eq_position && prev_has_version && curr_has_version && version_differs)
}

/// Judges the truncation and next-marker flags of an S3 `ListObjectVersions` page.
#[cfg_attr(verus_keep_ghost, verus_spec(tail =>
    ensures
        ((is_truncated matches Some(false)) && !has_next_marker && !has_next_version) ==> (tail is End),
        ((is_truncated matches Some(true)) && has_next_marker) ==> (tail is More),
        (!((is_truncated matches Some(false)) && !has_next_marker && !has_next_version)
            && !((is_truncated matches Some(true)) && has_next_marker)) ==> (tail is Invalid),
))]
pub fn version_page_continuation_action(
    is_truncated: Option<bool>,
    has_next_marker: bool,
    has_next_version: bool,
) -> VersionPageTail {
    match (is_truncated, has_next_marker, has_next_version) {
        (Some(false), false, false) => VersionPageTail::End,
        (Some(true), true, _) => VersionPageTail::More,
        _ => VersionPageTail::Invalid,
    }
}

/// Validates that a version page's next marker matches the boundary of the greatest physical key on the page.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        (has_last && has_version) ==> (ok == (marker_starts_with_last && matches_last_entry)),
        !(has_last && has_version) ==> (ok == marker_eq_position),
))]
pub fn version_boundary_valid(
    has_last: bool,
    has_version: bool,
    marker_starts_with_last: bool,
    matches_last_entry: bool,
    marker_eq_position: bool,
) -> bool {
    if has_last && has_version {
        marker_starts_with_last && matches_last_entry
    } else {
        marker_eq_position
    }
}

/// Checks that a version listing response's effective `max_keys` bound is positive and covers `returned`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (({
            let bound: i32 = match reported_max {
                Some(m) => if m < requested_max { m } else { requested_max },
                None => requested_max,
            };
            bound > 0 && returned <= bound as usize
        })),
))]
pub fn version_page_bound_valid(reported_max: Option<i32>, requested_max: i32, returned: usize) -> bool {
    let bound = match reported_max {
        Some(m) => if m < requested_max { m } else { requested_max },
        None => requested_max,
    };
    bound > 0 && returned <= bound as usize
}

/// Checks that all echoed scope, marker, delimiter, encoding, and prefix invariants hold on a version page.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (bucket_ok && prefix_ok && key_marker_ok && version_marker_ok
            && encoding_none && delimiter_empty && common_prefixes_empty && entries_under_prefix),
))]
pub fn version_request_scope_matches(
    bucket_ok: bool,
    prefix_ok: bool,
    key_marker_ok: bool,
    version_marker_ok: bool,
    encoding_none: bool,
    delimiter_empty: bool,
    common_prefixes_empty: bool,
    entries_under_prefix: bool,
) -> bool {
    bucket_ok && prefix_ok && key_marker_ok && version_marker_ok
        && encoding_none && delimiter_empty && common_prefixes_empty && entries_under_prefix
}

/// Checks that all echoed scope and continuation invariants hold on a `ListObjectsV2` child page.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (bucket_ok && prefix_ok && delimiter_ok && token_ok && start_after_empty && next_token_advances),
))]
pub fn child_request_scope_matches(
    bucket_ok: bool,
    prefix_ok: bool,
    delimiter_ok: bool,
    token_ok: bool,
    start_after_empty: bool,
    next_token_advances: bool,
) -> bool {
    bucket_ok && prefix_ok && delimiter_ok && token_ok && start_after_empty && next_token_advances
}

/// Classifies child-listing pagination tail and consistency from scope validity, truncation, and next cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (bound && (is_truncated matches Some(false)) && !has_nonempty_cursor) ==> (step is End),
        (bound && has_nonempty_cursor && (is_truncated matches Some(true))) ==> (step is MoreConsistent),
        (bound && has_nonempty_cursor && !(is_truncated matches Some(true))) ==> (step is MoreInconsistent),
        (!bound || (!has_nonempty_cursor && !(is_truncated matches Some(false)))) ==> (step is Unknown),
))]
pub fn child_pagination_step(
    bound: bool,
    is_truncated: Option<bool>,
    has_nonempty_cursor: bool,
) -> ChildPaginationStep {
    if !bound {
        ChildPaginationStep::Unknown
    } else if has_nonempty_cursor {
        match is_truncated {
            Some(true) => ChildPaginationStep::MoreConsistent,
            _ => ChildPaginationStep::MoreInconsistent,
        }
    } else {
        match is_truncated {
            Some(false) => ChildPaginationStep::End,
            _ => ChildPaginationStep::Unknown,
        }
    }
}

/// Whether an observed HEAD response matches the expected size and owning upload operation ID.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (meta_size == expected_size && op_matches),
))]
pub fn owned_upload_head_matches(meta_size: u64, expected_size: u64, op_matches: bool) -> bool {
    meta_size == expected_size && op_matches
}

/// Settles a `NoSuchUpload` observation against HEAD size, tag-stable body read-back, digest, and operation ID.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    ensures
        !size_matches ==> (verdict is Mismatch),
        (size_matches && !body_read_present) ==> (verdict is AbsentChanged),
        (size_matches && body_read_present && !body_len_matches) ==> (verdict is Mismatch),
        (size_matches && body_read_present && body_len_matches && digest_matches && op_matches) ==> (verdict is ContentAndOpMatch),
        (size_matches && body_read_present && body_len_matches && digest_matches && !op_matches) ==> (verdict is ContentOnlyMatch),
        (size_matches && body_read_present && body_len_matches && !digest_matches) ==> (verdict is ContentMismatch),
))]
pub fn ended_upload_verdict(
    size_matches: bool,
    body_read_present: bool,
    body_len_matches: bool,
    digest_matches: bool,
    op_matches: bool,
) -> EndedUploadVerdict {
    if !size_matches {
        EndedUploadVerdict::Mismatch
    } else if !body_read_present {
        EndedUploadVerdict::AbsentChanged
    } else if !body_len_matches {
        EndedUploadVerdict::Mismatch
    } else if !digest_matches {
        EndedUploadVerdict::ContentMismatch
    } else if op_matches {
        EndedUploadVerdict::ContentAndOpMatch
    } else {
        EndedUploadVerdict::ContentOnlyMatch
    }
}

/// Clamps an S3 listing page limit into S3's `[1, 1000]` range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        1 <= out && out <= 1000,
        limit < 1 ==> out == 1,
        (1 <= limit && limit <= 1000) ==> out == limit,
        limit > 1000 ==> out == 1000,
))]
pub fn clamp_s3_list_limit(limit: usize) -> usize {
    if limit < 1 {
        1
    } else if limit > 1000 {
        1000
    } else {
        limit
    }
}

/// Decides how physical erasure handles an error from `DeleteObject` for a listed version.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        ((status matches Some(403u16)) && !is_null_version && has_retention_hold) ==> (action is RecordHold),
        (!(status matches Some(403u16)) && is_404_condition) ==> (action is IgnoreMissing),
        (((status matches Some(403u16)) && (is_null_version || !has_retention_hold))
            || (!(status matches Some(403u16)) && !is_404_condition)) ==> (action is Fail),
))]
pub fn erase_delete_error_action(
    status: Option<u16>,
    is_404_condition: bool,
    is_null_version: bool,
    has_retention_hold: bool,
) -> EraseDeleteAction {
    match status {
        Some(403u16) => {
            if !is_null_version && has_retention_hold {
                EraseDeleteAction::RecordHold
            } else {
                EraseDeleteAction::Fail
            }
        }
        _ => {
            if is_404_condition {
                EraseDeleteAction::IgnoreMissing
            } else {
                EraseDeleteAction::Fail
            }
        }
    }
}
