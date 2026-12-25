//! Pure Verus-verified decision and window-bounds functions for
//! `database/src/feeds/adapter_changes.rs`.
//!
//! `verification/verus/w7_db_cell_sql_steps` mounts this file and `rust/crates/database` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BatchTimeSource {
    GenesisMin,
    CurrentCut,
    RecordedOrMin,
    BatchStorage,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OwnerTimeOutcome {
    GenesisMin,
    UseFallbackMin,
    MissingUnretained,
}

/// Clamps an optional scan event request to `[0, maximum]`.
#[cfg_attr(verus_keep_ghost, verus_spec(limit =>
    ensures
        limit <= maximum,
        (requested matches Some(n) && n <= maximum) ==> limit == n,
        (requested matches Some(n) && n > maximum) ==> limit == maximum,
        (requested is None) ==> limit == maximum,
))]
pub fn keyed_scan_limit(requested: Option<usize>, maximum: usize) -> usize {
    match requested {
        Some(n) if n <= maximum => n,
        _ => maximum,
    }
}

/// Whether a later erase boundary on another lane must be checked against a delivered receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(check =>
    ensures
        check == (erase_at > receipt_at && has_signed_route && !in_same_lane),
))]
pub fn other_lane_erase_requires_check(
    erase_at: u64,
    receipt_at: u64,
    has_signed_route: bool,
    in_same_lane: bool,
) -> bool {
    erase_at > receipt_at && has_signed_route && !in_same_lane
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

/// Whether `may_have_read` reports potential prior visibility for a label-scoped reader.
#[cfg_attr(verus_keep_ghost, verus_spec(may =>
    ensures
        may == (is_label_reader && (reads || may_read)),
))]
pub fn erased_label_reader_may_have_read(
    is_label_reader: bool,
    reads: bool,
    may_read: bool,
) -> bool {
    is_label_reader && (reads || may_read)
}
