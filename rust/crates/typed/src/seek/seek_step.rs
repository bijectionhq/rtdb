//! Pure verified decision steps for `seek.rs`.
//!
//! Covers ordered-prefix product capping, aggregate index label/shape/live-min
//! admission, residual-range discharge roles, ordered window restriction and
//! range counting, ordered-page refinement and batch-history coverage checks.
//!
//! `verification/verus/w9_typed_mem_steps` mounts this file and `rust/crates/typed` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum leading-value prefixes one query seeks an ordered index with (matches `seek::MAX_ORDERED_PREFIXES`).
pub const MAX_ORDERED_PREFIXES: usize = 1024;

/// Verdict for place-label visibility handling on a covered aggregate index.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlaceLabelCountVerdict {
    PassThrough,
    AdmittedPlaceCount,
    Refused,
}

/// Role of a filter column relative to an ordered index's pinned prefix and next-column window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SoughtRole {
    Pinned,
    Window,
    Free,
}

/// Decides how `aggregate_index` handles visibility labels when the label column is `_place`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PassThrough <==> !(is_place_label && is_count_shape),
        out is AdmittedPlaceCount <==> (is_place_label && is_count_shape && ordered_rows_ok),
        out is Refused <==> (is_place_label && is_count_shape && !ordered_rows_ok),
))]
pub fn place_label_count_verdict(
    is_place_label: bool,
    is_count_shape: bool,
    ordered_rows_ok: bool,
) -> PlaceLabelCountVerdict {
    if is_place_label && is_count_shape {
        if ordered_rows_ok {
            PlaceLabelCountVerdict::AdmittedPlaceCount
        } else {
            PlaceLabelCountVerdict::Refused
        }
    } else {
        PlaceLabelCountVerdict::PassThrough
    }
}

/// Classifies a column against an ordered index's pinned prefix and bounded next column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Pinned <==> in_pinned,
        out is Window <==> (!in_pinned && at_pinned_pos && next_bounded),
        out is Free <==> (!in_pinned && !(at_pinned_pos && next_bounded)),
))]
pub fn sought_column_role(
    in_pinned: bool,
    at_pinned_pos: bool,
    next_bounded: bool,
) -> SoughtRole {
    if in_pinned {
        SoughtRole::Pinned
    } else if at_pinned_pos && next_bounded {
        SoughtRole::Window
    } else {
        SoughtRole::Free
    }
}

/// Checks whether a next-column half-open range has at least one non-empty bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!lo_empty || !hi_empty),
))]
pub fn next_range_bounded(lo_empty: bool, hi_empty: bool) -> bool {
    !lo_empty || !hi_empty
}

/// Returns the number of open ranges produced by an `OrderedWindow`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        next_open ==> out == prefixes_len,
        !next_open ==> out == 0usize,
))]
pub fn ordered_window_range_count(next_open: bool, prefixes_len: usize) -> usize {
    if next_open {
        prefixes_len
    } else {
        0
    }
}

/// Checks whether an `OrderedWindow` narrows the place scan via prefixes or a next-column bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!(prefixes_len == 1usize && first_prefix_empty) || !lo_empty || !hi_empty),
))]
pub fn ordered_window_restricted(
    prefixes_len: usize,
    first_prefix_empty: bool,
    lo_empty: bool,
    hi_empty: bool,
) -> bool {
    !(prefixes_len == 1 && first_prefix_empty) || !lo_empty || !hi_empty
}

/// Advances the Cartesian prefix product for one pinned column if it remains within `MAX_ORDERED_PREFIXES`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (product as int * (if set_len > 1usize { set_len as int } else { 1int }) <= MAX_ORDERED_PREFIXES as int)
            ==> (out == Some((product * (if set_len > 1usize { set_len } else { 1usize })) as usize)),
        (product as int * (if set_len > 1usize { set_len as int } else { 1int }) > MAX_ORDERED_PREFIXES as int)
            ==> out is None,
))]
pub fn prefix_product_step(product: usize, set_len: usize) -> Option<usize> {
    let factor = if set_len > 1 { set_len } else { 1 };
    match product.checked_mul(factor) {
        Some(next) if next <= MAX_ORDERED_PREFIXES => Some(next),
        _ => None,
    }
}

/// Checks whether an ordered index satisfies a `Shape::LiveMin` request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_name && predicate_in_ranges && next_col_matches),
))]
pub fn live_min_index_admitted(
    same_name: bool,
    predicate_in_ranges: bool,
    next_col_matches: bool,
) -> bool {
    same_name && predicate_in_ranges && next_col_matches
}

/// Checks whether an aggregate index summary prefix must also decode the row id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!predicate_in_ranges && filter_uses_id),
))]
pub fn aggregate_summary_needs_id(predicate_in_ranges: bool, filter_uses_id: bool) -> bool {
    !predicate_in_ranges && filter_uses_id
}

/// Checks whether an `OrderedPage` has a single fully-pinned prefix leaving only row ids in the merge key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (omitted == columns_len && prefixes_len == 1usize),
))]
pub fn has_single_id_run(omitted: usize, columns_len: usize, prefixes_len: usize) -> bool {
    omitted == columns_len && prefixes_len == 1
}

/// Checks whether a candidate row passes the ordered-page filter and continuation cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            cursor_precedes
            && ((predicate_in_ranges && place_and_valid_ok) || (!predicate_in_ranges && predicate_matches))
        ),
))]
pub fn candidate_row_admitted(
    predicate_in_ranges: bool,
    place_and_valid_ok: bool,
    predicate_matches: bool,
    cursor_precedes: bool,
) -> bool {
    let eligible = if predicate_in_ranges {
        place_and_valid_ok
    } else {
        predicate_matches
    };
    eligible && cursor_precedes
}

/// Checks whether received point histories cover the requested candidate batch one-for-one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (received == requested),
))]
pub fn histories_cover_batch(requested: usize, received: usize) -> bool {
    received == requested
}

/// Checks whether a candidate ordered index strictly refines a previously chosen ordered page prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (leading > prev_prefix_len && prev_all_in_pinned),
))]
pub fn ordered_page_refinement_admitted(
    leading: usize,
    prev_prefix_len: usize,
    prev_all_in_pinned: bool,
) -> bool {
    leading > prev_prefix_len && prev_all_in_pinned
}

/// Checks whether constrained prefix sets cover all leading columns without introducing multi-value runs over a prior best.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sets_len >= leading && !(has_prev && extra_multi_value)),
))]
pub fn ordered_page_sets_admitted(
    sets_len: usize,
    leading: usize,
    has_prev: bool,
    extra_multi_value: bool,
) -> bool {
    sets_len >= leading && !(has_prev && extra_multi_value)
}

/// Checks whether an ordered index has at least one pinned column or a bounded next column to qualify as a seek candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pinned_len > 0usize || next_bounded),
))]
pub fn read_seek_score_admitted(pinned_len: usize, next_bounded: bool) -> bool {
    pinned_len > 0 || next_bounded
}

/// Checks whether spatial partition prefixes pin every declared partition column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sets_len == columns_len),
))]
pub fn spatial_prefixes_complete(sets_len: usize, columns_len: usize) -> bool {
    sets_len == columns_len
}

/// Computes the byte length consumed from `key` when `rest` bytes remain unread.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rest_len <= key_len ==> out == Some((key_len - rest_len) as usize),
        rest_len > key_len ==> out is None,
))]
pub fn consumed_prefix_len(key_len: usize, rest_len: usize) -> Option<usize> {
    if rest_len <= key_len {
        Some(key_len - rest_len)
    } else {
        None
    }
}
