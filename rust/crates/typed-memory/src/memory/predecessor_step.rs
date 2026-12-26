//! Pure verified decision steps and state machines for `typed-memory::memory::predecessor`.
//!
//! Covers single-key probe dispatch, guard table scan skipping, unchanged-at-head short
//! circuiting, empty history validation, expiring-row window bounds and qualification,
//! unit-binding closure, receipt context validation, expiry timestamp clamping, unique
//! slice upper bounds, scoped holder admission, layout witness context/unchanged checks,
//! answer replay event triggers, and ended-deadline triggers.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `probed_rows` should take the direct single-key `get_key_value` fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(direct =>
    ensures
        direct <==> (keys_len == 1usize),
))]
pub(crate) fn probed_rows_direct_lookup(keys_len: usize) -> bool {
    keys_len == 1
}

/// Whether a table touched by a selection guard requires scanning its rows for erasure/ledger dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(scan =>
    ensures
        scan <==> (!unit_keys_empty || is_bound || is_hold),
))]
pub(crate) fn guard_table_needs_unit_scan(
    unit_keys_empty: bool,
    is_bound: bool,
    is_hold: bool,
) -> bool {
    !unit_keys_empty || is_bound || is_hold
}

/// Whether an `Unchanged` guard anchored at `head` on a non-expiring table produces empty changes immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip <==> (since == head && !table_expires),
))]
pub(crate) fn unchanged_at_head_skips_history(
    since: u64,
    head: u64,
    table_expires: bool,
) -> bool {
    since == head && !table_expires
}

/// Whether an empty history range after `since` is a quiet verdict (`since == head`) rather than unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (since == head),
))]
pub(crate) fn history_empty_is_ok(since: u64, head: u64) -> bool {
    since == head
}

/// Returns the inclusive lower expiry timestamp `since_time + 1` when `since_time < commit_time`, else `None`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (since_time < commit_time) ==> (out matches Some(lo) && lo == since_time + 1 && lo <= commit_time),
        (since_time >= commit_time) ==> (out is None),
))]
pub(crate) fn expiring_window_open(since_time: i64, commit_time: i64) -> Option<i64> {
    if since_time < commit_time {
        Some(since_time + 1)
    } else {
        None
    }
}

/// Whether a visible row qualifies as expiring between `since_time` and `commit_time`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (admits_place && has_expires && live_at_since && !live_at_commit),
))]
pub(crate) fn expiring_row_qualifies(
    admits_place: bool,
    has_expires: bool,
    live_at_since: bool,
    live_at_commit: bool,
) -> bool {
    admits_place && has_expires && live_at_since && !live_at_commit
}

/// Whether a proposed unit binding is already closed at its anchor cell.
#[cfg_attr(verus_keep_ghost, verus_spec(closed =>
    ensures
        closed <==> (same_cell && anchor_erased),
))]
pub(crate) fn unit_binding_closed_at_anchor(same_cell: bool, anchor_erased: bool) -> bool {
    same_cell && anchor_erased
}

/// Whether a `receipt` lookup matches this predecessor view's principal and retry key.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches <==> (principal_matches && retry_key_matches),
))]
pub(crate) fn receipt_context_matches(
    principal_matches: bool,
    retry_key_matches: bool,
) -> bool {
    principal_matches && retry_key_matches
}

/// Clamps an expiry-version lookup timestamp below `i64::MAX` (`min(time, i64::MAX - 1)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= i64::MAX - 1,
        (time < i64::MAX) ==> (out == time),
        (time == i64::MAX) ==> (out == i64::MAX - 1),
))]
pub(crate) fn expiry_lookup_time_clamped(time: i64) -> i64 {
    if time < i64::MAX {
        time
    } else {
        i64::MAX - 1
    }
}

/// Computes the saturating half-open upper instant `time.saturating_add(1)` for a unique-holder point slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (time < i64::MAX) ==> (out == time + 1),
        (time == i64::MAX) ==> (out == i64::MAX),
))]
pub(crate) fn unique_slice_upper_bound(time: i64) -> i64 {
    if time < i64::MAX {
        time + 1
    } else {
        i64::MAX
    }
}

/// Whether an overlapping row qualifies as a live scoped holder at the queried instant.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (valid_contains && live_at_time),
))]
pub(crate) fn scoped_holder_admitted(valid_contains: bool, live_at_time: bool) -> bool {
    valid_contains && live_at_time
}

/// Whether a `LayoutWitness` matches the predecessor's principal, unrestricted scope, and head bound.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (principal_matches && unrestricted_scope && observed <= head),
))]
pub(crate) fn layout_witness_context_valid(
    principal_matches: bool,
    unrestricted_scope: bool,
    observed: u64,
    head: u64,
) -> bool {
    principal_matches && unrestricted_scope && observed <= head
}

/// Whether a reaction layout witness remains unchanged across incarnation and stored layout.
#[cfg_attr(verus_keep_ghost, verus_spec(unchanged =>
    ensures
        unchanged <==> (same_incarnation && same_layout),
))]
pub(crate) fn layout_witness_unchanged(
    same_incarnation: bool,
    same_layout: bool,
) -> bool {
    same_incarnation && same_layout
}

/// Whether a retained event before the answer's cut may have invalidated the recorded answer.
#[cfg_attr(verus_keep_ghost, verus_spec(triggers =>
    ensures
        is_total ==> (triggers <==> (event_erased && place_admitted)),
        !is_total ==> (triggers <==> (
            predicate_selected
            && (reads_expiry || live_at_cut)
            && (event_erased || (!reads_expiry && !live_at_time))
        )),
))]
pub(crate) fn answer_event_triggers_replay(
    is_total: bool,
    event_erased: bool,
    place_admitted: bool,
    predicate_selected: bool,
    reads_expiry: bool,
    live_at_cut: bool,
    live_at_time: bool,
) -> bool {
    if is_total {
        event_erased && place_admitted
    } else {
        predicate_selected
            && (reads_expiry || live_at_cut)
            && (event_erased || (!reads_expiry && !live_at_time))
    }
}

/// Whether `ended_deadlines` should return the row's held deadlines (`nothing_left || row_ended`).
#[cfg_attr(verus_keep_ghost, verus_spec(emit =>
    ensures
        emit <==> (nothing_left || row_ended),
))]
pub(crate) fn ended_deadlines_triggered(nothing_left: bool, row_ended: bool) -> bool {
    nothing_left || row_ended
}
