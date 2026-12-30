//! Pure verified state-decision and accounting steps for `persisted/read_set/reader.rs`.
//!
//! Covers range-history shared-pass gating, seek prefetch window sizing and room
//! bounds, spent-window search doubling, nomination prefetch gating, waiting-key
//! memory accounting, feed redaction probing, effective seek zone-map query routing,
//! seek-version mode dispatch, plain IID chunk validation, and history-file checks.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Explicit archive bounds survive even when they extend beyond the default window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures captured is None ==> out == default, captured matches Some(window) ==> out == window,
))]
pub(super) fn cold_window<W>(captured: Option<W>, default: W) -> W {
    match captured {
        Some(window) => window,
        None => default,
    }
}

/// A history scan cannot discard a file just because the file predates the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> at_head, out matches Some(time) ==> time == floor,
))]
pub(super) fn file_floor<T>(at_head: bool, floor: T) -> Option<T> {
    if at_head { Some(floor) } else { None }
}

/// A seek that requires a standing version must retain the cut's endpoint convention.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> standing, out matches Some((time, head)) ==> time == floor && head == at_head,
))]
pub(super) fn standing_limit(standing: bool, floor: i64, at_head: bool) -> Option<(i64, bool)> {
    if standing { Some((floor, at_head)) } else { None }
}

/// Passing the read caps cannot bring back a row of a dropped generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !within_caps || hidden_by_drop,
))]
pub(super) fn shows_header(within_caps: bool, hidden_by_drop: bool) -> bool {
    within_caps && !hidden_by_drop
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LiveNameMode {
    Ordered,
    Collect,
    Exhausted,
}

/// Only binary ranges over binary segments can be walked in order without collecting keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ordered <==> (binary_ranges && binary_segments),
    out is Exhausted <==> (windowed && !(binary_ranges && binary_segments)),
    out is Collect <==> (!windowed && !(binary_ranges && binary_segments)),
))]
pub(super) fn live_name_mode_step(binary_ranges: bool, binary_segments: bool, windowed: bool) -> LiveNameMode {
    if binary_ranges && binary_segments { LiveNameMode::Ordered }
    else if windowed { LiveNameMode::Exhausted }
    else { LiveNameMode::Collect }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LiveNameRead {
    Skip,
    IdOnly,
    WithUnits,
}

/// Columns after the identity are needed to judge unit erasures before a put can nominate its key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Skip <==> (!put || !admitted),
    out is IdOnly <==> (put && admitted && columns <= 1),
    out is WithUnits <==> (put && admitted && columns > 1),
))]
pub(super) fn live_name_read_step(put: bool, admitted: bool, columns: usize) -> LiveNameRead {
    if !put || !admitted { LiveNameRead::Skip }
    else if columns > 1 { LiveNameRead::WithUnits }
    else { LiveNameRead::IdOnly }
}

/// Keep the decoded put's own identity only if the projection survives both visibility checks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if admitted && !hidden { id } else { None }),
))]
pub(super) fn masked_live_name_step<T>(id: Option<T>, hidden: bool, admitted: bool) -> Option<T> {
    if hidden || !admitted { None } else { id }
}

/// A full read and a projection already naming this column both keep it in the answer.
/// Only a column borrowed for masking goes back after judgment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if requested == Some(false) { Some(column) } else { None }),
))]
pub(super) fn extra_mask_column<C>(requested: Option<bool>, column: C) -> Option<C> {
    match requested {
        Some(false) => Some(column),
        Some(true) | None => None,
    }
}

/// A staged predecessor must satisfy both the caller's position and the snapshot cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= position, out <= cut, out == position || out == cut,
))]
pub(super) fn staged_through(position: u64, cut: u64) -> u64 {
    if position < cut { position } else { cut }
}

/// A sliced prefix counts just the assigned instant.
/// The exclusive endpoint cannot advance past the timestamp sentinel.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> sliced,
        out matches Some((lo, hi)) ==> lo == at && hi == (if at == i64::MAX { at as int } else { at + 1 }),
))]
pub(super) fn count_slice(sliced: bool, at: i64) -> Option<(i64, i64)> {
    if !sliced { return None; }
    let end = if at == i64::MAX { at } else { at + 1 };
    Some((at, end))
}

/// Count a distinct visible row once for its group, retaining the largest size reached by any group.
/// An ungrouped count has a single group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (if group == u64::MAX { group as int } else { group + 1 }),
        out.1 >= out.0 && out.1 >= largest,
        out.1 == out.0 || out.1 == largest,
))]
pub(super) fn add_counted(group: u64, largest: u64) -> (u64, u64) {
    let next = if group == u64::MAX { group } else { group + 1 };
    (next, if next > largest { next } else { largest })
}

/// Whether `range_history` uses a shared second pass instead of per-entity point reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entry_count > 8usize),
))]
pub fn range_uses_shared_pass(entry_count: usize) -> bool {
    entry_count > 8
}

/// Bounded lookahead window for nomination prefetch: caps at 2 when untouched and `wanted <= 2`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= lookahead,
        wanted matches Some(w) ==> (
            (untouched && w <= 2usize) ==> (out <= 2usize && (out == lookahead || out == 2usize))
        ),
        wanted matches Some(w) ==> (
            !(untouched && w <= 2usize) ==> out == lookahead
        ),
        wanted is None ==> out == lookahead,
))]
pub fn prefetch_window_size(untouched: bool, wanted: Option<usize>, lookahead: usize) -> usize {
    let narrow = match wanted {
        Some(w) => untouched && w <= 2,
        None => false,
    };
    if narrow {
        if lookahead < 2 { lookahead } else { 2 }
    } else {
        lookahead
    }
}

/// Doubles the spent-window search batch size without overflow, capping at `cap`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= cap,
        (search as int * 2 <= cap as int) ==> out as int == search as int * 2,
        (search as int * 2 > cap as int) ==> out == cap,
))]
pub fn spent_search_step(search: usize, cap: usize) -> usize {
    let doubled = if search <= usize::MAX / 2 {
        search * 2
    } else {
        usize::MAX
    };
    if doubled <= cap { doubled } else { cap }
}

/// Whether nomination uses asynchronous page prefetch (no row allowance, lookahead > 1, multiple pages).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_allowance && lookahead > 1usize && page_count > 1usize),
))]
pub fn use_nomination_prefetch(has_allowance: bool, lookahead: usize, page_count: usize) -> bool {
    !has_allowance && lookahead > 1 && page_count > 1
}

/// Whether a seek entry stops immediately with an empty result (`wanted == Some(0)` or allowance ended).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        wanted matches Some(w) ==> (out <==> (w == 0usize || allowance_ended)),
        wanted is None ==> (out <==> allowance_ended),
))]
pub fn seek_skip_entry(wanted: Option<usize>, allowance_ended: bool) -> bool {
    match wanted {
        Some(0) => true,
        _ => allowance_ended,
    }
}

/// Saturating memory-byte increment `current + key_len + each` for `WaitingKeys::add`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (current as int + key_len as int + each as int <= usize::MAX as int)
            ==> out as int == current as int + key_len as int + each as int,
        (current as int + key_len as int + each as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn waiting_keys_add_bytes(current: usize, key_len: usize, each: usize) -> usize {
    let with_key = if key_len <= usize::MAX - current {
        current + key_len
    } else {
        usize::MAX
    };
    if each <= usize::MAX - with_key {
        with_key + each
    } else {
        usize::MAX
    }
}

/// Saturating memory-byte decrement `current - (bytes + keys * each)` for `WaitingKeys::remove`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (bytes as int + keys as int * each as int <= current as int)
            ==> out as int == current as int - (bytes as int + keys as int * each as int),
        (bytes as int + keys as int * each as int > current as int)
            ==> out == 0usize,
))]
pub fn waiting_keys_remove_bytes(
    current: usize,
    bytes: usize,
    keys: usize,
    each: usize,
) -> usize {
    let overhead = match keys.checked_mul(each) {
        Some(v) => v,
        None => return 0,
    };
    let released = match bytes.checked_add(overhead) {
        Some(v) => v,
        None => return 0,
    };
    if released <= current {
        current - released
    } else {
        0
    }
}

/// Whether `visit_feed` must probe a put's unit columns before full projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (identity_len > 1usize || has_mask_slot),
))]
pub fn feed_probe_required(identity_len: usize, has_mask_slot: bool) -> bool {
    identity_len > 1 || has_mask_slot
}

/// Routing for constructing the effective zone-map query in `seek_projecting_with_zone_map`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeekQueryMode {
    AugmentQuery,
    BorrowQuery,
    UnrestrictedClosed,
    None,
}

/// Selects how caller `zone_map` and snapshot closed units combine into the effective seek query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AugmentQuery <==> (has_query && prune_closed && digests_empty && has_closed_units),
        out is BorrowQuery <==> (has_query && !(prune_closed && digests_empty && has_closed_units)),
        out is UnrestrictedClosed <==> (!has_query && has_closed_units),
        out is None <==> (!has_query && !has_closed_units),
))]
pub fn effective_seek_query_mode(
    has_query: bool,
    prune_closed: bool,
    digests_empty: bool,
    has_closed_units: bool,
) -> SeekQueryMode {
    if has_query {
        if prune_closed && digests_empty && has_closed_units {
            SeekQueryMode::AugmentQuery
        } else {
            SeekQueryMode::BorrowQuery
        }
    } else if has_closed_units {
        SeekQueryMode::UnrestrictedClosed
    } else {
        SeekQueryMode::None
    }
}

/// Version-selection mode for `SeekVersions::decided_on`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeekVersionsMode {
    VisibleAt,
    VisibleAll,
}

/// Routes index tables to `VisibleAt`, and ordinary tables to `VisibleAll`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is VisibleAt <==> (is_index_table),
        out is VisibleAll <==> (!is_index_table),
))]
pub fn seek_versions_mode(is_index_table: bool) -> SeekVersionsMode {
    if is_index_table {
        SeekVersionsMode::VisibleAt
    } else {
        SeekVersionsMode::VisibleAll
    }
}

/// Whether `collect_matching_page_rows` can use the sorted plain-IID 16-byte chunk fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (iids_sorted && tail_empty),
))]
pub fn plain_iid_chunk_valid(iids_sorted: bool, tail_empty: bool) -> bool {
    iids_sorted && tail_empty
}

/// Whether `open_history_files` must fail because tries exist without a table directory entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_entry && !tries_empty),
))]
pub fn open_history_missing_entry(has_entry: bool, tries_empty: bool) -> bool {
    !has_entry && !tries_empty
}
