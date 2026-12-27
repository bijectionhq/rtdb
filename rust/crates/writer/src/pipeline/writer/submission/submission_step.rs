//! Pure Verus-verified burst-intake, evidence-archiver coalescing, side-refresh, receipt-advance,
//! and reply-settlement decisions for `writer/src/pipeline/writer/submission.rs`.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a newly queued full-evidence archive job replaces the pending coalesced job.
#[cfg_attr(verus_keep_ghost, verus_spec(replace =>
    ensures
        replace == (!has_pending || new_through > queued_through),
))]
pub fn coalesce_pending_evidence(
    has_pending: bool,
    new_through: u64,
    queued_through: u64,
) -> bool {
    !has_pending || new_through > queued_through
}

/// Computes the pipeline intake depth for a burst turn (`1` before publication, `depth` in foreground).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_before_publication ==> out == 1,
        !is_before_publication ==> out == depth,
))]
pub fn turn_intake_depth(is_before_publication: bool, depth: usize) -> usize {
    if is_before_publication { 1 } else { depth }
}

/// Whether `abort_burst` must drain in-flight, unclaimed, or pending-prepare batches before failing.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (!flight_empty || !unclaimed_empty || !pending_empty),
))]
pub fn abort_needs_abandon(
    flight_empty: bool,
    unclaimed_empty: bool,
    pending_empty: bool,
) -> bool {
    !flight_empty || !unclaimed_empty || !pending_empty
}

/// Computes the parallel preparation chunk width after a wall-ahead rewind (`>= 1`).
#[cfg_attr(verus_keep_ghost, verus_spec(width =>
    requires
        prepare_width >= 1,
    ensures
        width >= 1,
        parallel ==> width == prepare_width,
        !parallel ==> width == 1,
))]
pub fn rewound_prepare_width(parallel: bool, prepare_width: usize) -> usize {
    if parallel { prepare_width } else { 1 }
}

/// Whether `SideRefresh` holds no active task, no pending repairs, and no held tail.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (!has_active && pending_empty && held_empty),
))]
pub fn side_refresh_is_empty(has_active: bool, pending_empty: bool, held_empty: bool) -> bool {
    !has_active && pending_empty && held_empty
}

/// Updates the remaining member count of an active side-refresh cohort, returning `(next_remaining, done)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        batch_len <= remaining ==> out.0 == remaining - batch_len,
        batch_len > remaining ==> out.0 == 0,
        out.1 == (out.0 == 0),
))]
pub fn side_refresh_advance(remaining: usize, batch_len: usize) -> (usize, bool) {
    let next = if batch_len <= remaining { remaining - batch_len } else { 0 };
    (next, next == 0)
}

/// Whether a prefetched durable receipt cut qualifies for batch receipt advancement.
#[cfg_attr(verus_keep_ghost, verus_spec(candidate =>
    ensures
        candidate == (same_generation && !same_cut && pos < durable_pos),
))]
pub fn receipt_position_candidate(
    same_generation: bool,
    same_cut: bool,
    pos: u64,
    durable_pos: u64,
) -> bool {
    same_generation && !same_cut && pos < durable_pos
}

/// Whether a prefetched receipt can advance directly via the fast untouched-receipt path.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (same_generation && covered && untouched),
))]
pub fn receipt_fast_advance_eligible(
    same_generation: bool,
    covered: bool,
    untouched: bool,
) -> bool {
    same_generation && covered && untouched
}

/// Whether a staged write's metadata changes (index changes or table renewals) invalidate receipt-only scanning.
#[cfg_attr(verus_keep_ghost, verus_spec(invalidates =>
    ensures
        invalidates == (has_index_changes || renews_tables),
))]
pub fn receipt_write_invalidates_scan(has_index_changes: bool, renews_tables: bool) -> bool {
    has_index_changes || renews_tables
}

/// Whether a staged write position lies past the acknowledged `durable_pos` boundary of receipt scanning.
#[cfg_attr(verus_keep_ghost, verus_spec(past =>
    ensures
        past == (pos > durable_pos),
))]
pub fn receipt_scan_past_durable(pos: u64, durable_pos: u64) -> bool {
    pos > durable_pos
}

/// Whether `JoinedRetries::settle_parts` can take the synchronous fast reply path (no retries, no labels, not typed).
#[cfg_attr(verus_keep_ghost, verus_spec(fast =>
    ensures
        fast == (!has_retries && !has_labels && !owes_frame),
))]
pub fn settle_parts_fast_path(has_retries: bool, has_labels: bool, owes_frame: bool) -> bool {
    !has_retries && !has_labels && !owes_frame
}

#[derive(Clone, Copy)]
pub(super) enum Arrival { Barrier, Queue, CheckRefresh }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Barrier <==> !batchable,
    out is Queue <==> batchable && idle,
    out is CheckRefresh <==> batchable && !idle,
))]
pub(super) fn arrival(batchable: bool, idle: bool) -> Arrival {
    if !batchable { Arrival::Barrier } else if idle { Arrival::Queue } else { Arrival::CheckRefresh }
}

/// Only a member-specific time ceiling can be repaired by restaging a wall-ahead refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if member_ceiling { Some(wall) } else { None },
))]
pub(super) fn retry_wall(wall: i64, member_ceiling: bool) -> Option<i64> {
    if member_ceiling { Some(wall) } else { None }
}
