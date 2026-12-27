//! Pure verified decision steps and state machines for `typed::maintained::fused_top_k`.
//!
//! Covers fused top-K seed bounds, leg seed validation, active/complete/truncated
//! state predicates, leg-count matching, batch recompute gating, 1-based RRF rank
//! conversion, deduplicated leg byte subtraction, partner join seed bounds and
//! bucket totals, fanout/total admission caps, and guard-only update gating.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Validates `MaintainedExactFusedTopK::new` leg count and `limit` bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (2 <= legs_len && legs_len <= max_components && 1 <= limit && limit <= max_window),
))]
pub(crate) fn fused_seed_bounds_valid(
    legs_len: usize,
    limit: usize,
    max_components: usize,
    max_window: usize,
) -> bool {
    legs_len >= 2 && legs_len <= max_components && limit >= 1 && limit <= max_window
}

/// Validates that one seeded fused component leg has the certified window limit and is not poisoned.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (leg_limit == max_window && !leg_poisoned),
))]
pub(crate) fn fused_leg_seed_valid(
    leg_limit: usize,
    max_window: usize,
    leg_poisoned: bool,
) -> bool {
    leg_limit == max_window && !leg_poisoned
}

/// Whether all fused legs are complete and the fused operator itself is unpoisoned.
#[cfg_attr(verus_keep_ghost, verus_spec(complete =>
    ensures
        complete <==> (!is_poisoned && all_legs_complete),
))]
pub(crate) fn fused_all_legs_complete_flag(is_poisoned: bool, all_legs_complete: bool) -> bool {
    !is_poisoned && all_legs_complete
}

/// Whether pre-`require_all` truncation is observable (unpoisoned and `current_truncated`).
#[cfg_attr(verus_keep_ghost, verus_spec(truncated =>
    ensures
        truncated <==> (!is_poisoned && current_truncated),
))]
pub(crate) fn fused_truncated_flag(is_poisoned: bool, current_truncated: bool) -> bool {
    !is_poisoned && current_truncated
}

/// Whether a per-leg input slice length matches the operator's leg count.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches <==> (given == expected),
))]
pub(crate) fn fused_leg_count_matches(given: usize, expected: usize) -> bool {
    given == expected
}

/// A vector change can affect eligibility even when its ranked window stays quiet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_ceiling && changes > 0),
))]
pub(crate) fn ceiling_batch(has_ceiling: bool, changes: usize) -> bool {
    has_ceiling && changes != 0
}

/// Whether a fused batch step must recompute RRF scores and rankings.
#[cfg_attr(verus_keep_ghost, verus_spec(recompute =>
    ensures
        recompute <==> (any_leg_changed || any_ceiling_batch),
))]
pub(crate) fn fused_batch_needs_recompute(
    any_leg_changed: bool,
    any_ceiling_batch: bool,
) -> bool {
    any_leg_changed || any_ceiling_batch
}

/// Converts a 0-based leg snapshot position into a 1-based `u32` RRF rank, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(rank) ==> (rank >= 1u32 && rank as int == position as int + 1),
        out is None ==> (position as int + 1 > u32::MAX as int),
))]
pub(crate) fn fused_leg_position_rank(position: usize) -> Option<u32> {
    if position < u32::MAX as usize {
        Some((position as u32) + 1)
    } else {
        None
    }
}

/// Whether pre-`require_all` fused candidates exceeded `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(truncated =>
    ensures
        truncated <==> (ranked_len > limit),
))]
pub(crate) fn fused_window_truncated(ranked_len: usize, limit: usize) -> bool {
    ranked_len > limit
}

/// Computes a leg's own non-repeated retained bytes `retained.saturating_sub(repeated)`.
#[cfg_attr(verus_keep_ghost, verus_spec(own =>
    ensures
        (retained >= repeated) ==> (own == retained - repeated),
        (retained < repeated) ==> (own == 0u64),
        own <= retained,
))]
pub(crate) fn fused_leg_own_bytes(retained: u64, repeated: u64) -> u64 {
    if retained >= repeated {
        retained - repeated
    } else {
        0
    }
}

/// Validates `MaintainedRankedJoinState::new_repaired` positive limits and total row cap.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (pair_limit > 0 && max_fanout > 0 && max_total > 0 && by_row_len <= max_total),
))]
pub(crate) fn partner_seed_bounds_valid(
    pair_limit: usize,
    max_fanout: usize,
    max_total: usize,
    by_row_len: usize,
) -> bool {
    pair_limit > 0 && max_fanout > 0 && max_total > 0 && by_row_len <= max_total
}

/// Validates that one seeded partner bucket belongs to `left_keys` and respects `max_fanout`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (in_left_keys && bucket_len <= max_fanout),
))]
pub(crate) fn partner_bucket_seed_valid(
    in_left_keys: bool,
    bucket_len: usize,
    max_fanout: usize,
) -> bool {
    in_left_keys && bucket_len <= max_fanout
}

/// Checked running sum `current + bucket_len` when auditing partner bucket cardinality.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total >= current && total as int == current as int + bucket_len as int),
        out is None ==> (current as int + bucket_len as int > usize::MAX as int),
))]
pub(crate) fn partner_bucket_total_next(current: usize, bucket_len: usize) -> Option<usize> {
    current.checked_add(bucket_len)
}

/// Whether inserting one more partner row stays strictly within both total and per-key fanout caps.
#[cfg_attr(verus_keep_ghost, verus_spec(allowed =>
    ensures
        allowed <==> (total_rows < max_total && current_fanout < max_fanout),
))]
pub(crate) fn partner_can_insert_row(
    total_rows: usize,
    max_total: usize,
    current_fanout: usize,
    max_fanout: usize,
) -> bool {
    total_rows < max_total && current_fanout < max_fanout
}

/// Whether `update_guard_left_keys` should apply its update (unpoisoned and guard-only).
#[cfg_attr(verus_keep_ghost, verus_spec(allowed =>
    ensures
        allowed <==> (!is_poisoned && !partner_complete),
))]
pub(crate) fn partner_guard_can_update(is_poisoned: bool, partner_complete: bool) -> bool {
    !is_poisoned && !partner_complete
}
