//! Pure Verus-verified decision and window-bounds functions for
//! `database/src/feeds/adapter_changes.rs`.
//!
//! `verification/verus/w7_db_cell_sql_steps` mounts this file and `rust/crates/database` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchTimeSource {
    GenesisMin,
    CurrentCut,
    RecordedOrMin,
    BatchStorage,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerTimeOutcome {
    GenesisMin,
    UseFallbackMin,
    MissingUnretained,
}

/// Clamps an optional scan event request to `[0, maximum]`.
#[cfg_attr(verus_keep_ghost, verus_spec(limit =>
    ensures
        limit <= maximum,
        requested matches Some(n) ==> (n <= maximum ==> limit == n) && (n > maximum ==> limit == maximum),
        (requested is None) ==> limit == maximum,
))]
pub fn keyed_scan_limit(requested: Option<usize>, maximum: usize) -> usize {
    match requested {
        Some(n) if n <= maximum => n,
        _ => maximum,
    }
}

/// Whether an unsigned erase boundary falls inside `(after, through]` and has not been checked or named.
#[cfg_attr(verus_keep_ghost, verus_spec(check =>
    ensures
        check == (erase_at > after && erase_at <= through && !already_checked && !named_by_route),
))]
pub fn unsigned_erase_requires_check(
    erase_at: u64,
    after: u64,
    through: u64,
    already_checked: bool,
    named_by_route: bool,
) -> bool {
    erase_at > after && erase_at <= through && !already_checked && !named_by_route
}

/// Whether a keyed owner receipt falls within `through`, an optional `frontier`, and request retention.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (pos_at <= through && !past_frontier && retains_event),
))]
pub fn keyed_receipt_within_window(
    pos_at: u64,
    through: u64,
    past_frontier: bool,
    retains_event: bool,
) -> bool {
    pos_at <= through && !past_frontier && retains_event
}

/// Whether `read_adapter_owner_changes` rejects a cursor past the complete version across shards.
#[cfg_attr(verus_keep_ghost, verus_spec(past =>
    ensures
        past == (after > complete),
))]
pub fn owner_cursor_past_complete(after: u64, complete: u64) -> bool {
    after > complete
}

/// Whether `Nomination::signed` may use signed keyed postings for the requested window.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_basis && !placed && is_typed_table && !is_instant_series && !activity_uncertain),
))]
pub fn nomination_signed_eligible(
    same_basis: bool,
    placed: bool,
    is_typed_table: bool,
    is_instant_series: bool,
    activity_uncertain: bool,
) -> bool {
    same_basis && !placed && is_typed_table && !is_instant_series && !activity_uncertain
}

/// Computes the receipt lookahead target for signed nomination (`events.max(1).saturating_add(2)`).
#[cfg_attr(verus_keep_ghost, verus_spec(wanted =>
    ensures
        wanted >= 3,
        events == 0 ==> wanted == 3,
        (events >= 1 && events <= usize::MAX - 2) ==> wanted == events + 2,
        events > usize::MAX - 2 ==> wanted == usize::MAX,
))]
pub fn nomination_wanted_limit(events: usize) -> usize {
    let base = if events < 1 { 1 } else { events };
    if base <= usize::MAX - 2 {
        base + 2
    } else {
        usize::MAX
    }
}

/// Whether a closed version range `[first, through]` is non-empty.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (first <= through),
))]
pub fn window_range_nonempty(first: u64, through: u64) -> bool {
    first <= through
}

/// Selects the timestamp source for `batch_time_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(src =>
    ensures
        (position == 0) ==> (src is GenesisMin),
        (position != 0 && position == current_pos) ==> (src is CurrentCut),
        (position != 0 && position != current_pos && position > head_pos && position <= ordering_pos) ==> (src is RecordedOrMin),
        (position != 0 && position != current_pos && !(position > head_pos && position <= ordering_pos)) ==> (src is BatchStorage),
))]
pub fn batch_time_source(
    position: u64,
    current_pos: u64,
    head_pos: u64,
    ordering_pos: u64,
) -> BatchTimeSource {
    if position == 0 {
        BatchTimeSource::GenesisMin
    } else if position == current_pos {
        BatchTimeSource::CurrentCut
    } else if position > head_pos && position <= ordering_pos {
        BatchTimeSource::RecordedOrMin
    } else {
        BatchTimeSource::BatchStorage
    }
}

/// Resolves fallback when `owner_time` finds no timestamp in line clock or storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (version == 0) ==> (out is GenesisMin),
        (version != 0 && version == head_pos) ==> (out is UseFallbackMin),
        (version != 0 && version != head_pos) ==> (out is MissingUnretained),
))]
pub fn owner_time_fallback(version: u64, head_pos: u64) -> OwnerTimeOutcome {
    if version == 0 {
        OwnerTimeOutcome::GenesisMin
    } else if version == head_pos {
        OwnerTimeOutcome::UseFallbackMin
    } else {
        OwnerTimeOutcome::MissingUnretained
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (selected && at <= through),
))]
pub fn checks_boundary(at: u64, through: u64, selected: bool) -> bool {
    at <= through && selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (allowed && !(exact || touched)),
))]
pub fn needs_keyed_marker(exact: bool, allowed: bool, touched: bool) -> bool {
    !exact && allowed && !touched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_table && allowed && !(past || touched)),
))]
pub fn needs_scanned_marker(past: bool, same_table: bool, allowed: bool, touched: bool) -> bool {
    !past && same_table && allowed && !touched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_table && home && held && allowed),
))]
pub fn row_marker_source(same_table: bool, home: bool, held: bool, allowed: bool) -> bool {
    same_table && home && held && allowed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (admitted && !restricted),
))]
pub fn local_slot_allowed(restricted: bool, admitted: bool) -> bool {
    !restricted && admitted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (every && series && !empty && floor > after),
))]
pub fn missing_series_marks(every: bool, empty: bool, series: bool, after: u64, floor: u64) -> bool {
    every && !empty && series && after < floor
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn markers_respect_route_frontier_and_image_ownership() {
    assert!(needs_keyed_marker(false, true, false));
    assert!(!needs_keyed_marker(true, true, false));
    assert!(!needs_scanned_marker(true, true, true, false));
    assert!(!needs_scanned_marker(false, true, true, true));
    assert!(needs_scanned_marker(false, true, true, false));
    assert!(!row_marker_source(true, true, false, true));
    assert!(!row_marker_source(true, false, true, true));
    assert!(!local_slot_allowed(true, true));
    assert!(local_slot_allowed(false, true));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn selected_erases_include_the_end_and_restore_accepts_the_floor() {
    assert!(checks_boundary(9, 9, true));
    assert!(!checks_boundary(9, 8, true));
    assert!(!checks_boundary(9, 9, false));
    assert!(missing_series_marks(true, false, true, 8, 9));
    assert!(!missing_series_marks(true, false, true, 9, 9));
    assert!(!missing_series_marks(true, true, true, 8, 9));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> wanted == Some(held),
))]
pub fn nomination_full(wanted: Option<usize>, held: usize) -> bool {
    match wanted { Some(limit) => held == limit, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (empty_history || empty_cursor),
))]
pub fn empty_before_closing(empty_history: bool, empty_cursor: bool) -> bool {
    empty_history || empty_cursor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        first is None ==> out == through,
        first matches Some(at) ==> out == at,
))]
pub fn first_addressed(first: Option<u64>, through: u64) -> u64 {
    match first { Some(at) => at, None => through }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn nomination_reserves_lookahead_only_for_a_bounded_page() {
    assert!(!nomination_full(None, 0));
    assert!(!nomination_full(Some(3), 2));
    assert!(nomination_full(Some(3), 3));
    assert_eq!(first_addressed(None, 9), 9);
    assert_eq!(first_addressed(Some(4), 9), 4);
    assert!(empty_before_closing(false, true));
    assert!(empty_before_closing(true, false));
    assert!(!empty_before_closing(false, false));
}
