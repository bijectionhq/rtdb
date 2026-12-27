//! Pure verified decision steps and state machines for `typed::query::equijoin`.
//!
//! Covers probe/page/window/run admission bounds, join-mode right-column gating,
//! decimal-sum scale bounds, on-predicate match emission, unmatched end emission,
//! materialized-right key run/fanout accounting, chunk termination, and composite
//! batch/run validation.
//!
//! `verification/verus/w10_qqt_steps` mounts this file and `rust/crates/typed-engine` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum admitted slots per side and pairs per page (matches `equijoin::SIDE_LIMIT`).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const SIDE_LIMIT: usize = 1024;
/// Maximum join key columns (matches `join_key::MAX_JOIN_KEYS`).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const MAX_JOIN_KEYS: usize = 8;
/// Maximum decimal sum precision/scale (matches `model::MAX_DECIMAL_PRECISION`).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const MAX_DECIMAL_PRECISION: u8 = 38;

/// Emission decision when an `on_predicate` accepts a candidate right partner.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OnMatchEmit {
    Skip,
    EmitPair,
    EmitLeftAlone,
}

/// Running distinct-key and max-fanout counters for sorted materialized right keys.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KeyRunStats {
    pub distinct: u64,
    pub run_len: u64,
    pub max_fanout: u64,
}

/// Validates probe slice length against `SIDE_LIMIT`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len <= SIDE_LIMIT,
))]
pub fn probes_count_valid(len: usize) -> bool {
    len <= SIDE_LIMIT
}

/// Validates equality-join page window lengths and page `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            left_len <= SIDE_LIMIT
            && right_len <= SIDE_LIMIT
            && limit >= 1usize
            && limit <= SIDE_LIMIT
        ),
))]
pub fn page_window_valid(left_len: usize, right_len: usize, limit: usize) -> bool {
    left_len <= SIDE_LIMIT && right_len <= SIDE_LIMIT && limit >= 1 && limit <= SIDE_LIMIT
}

/// Validates that a grouped join reduction allows at least one group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> limit > 0usize,
))]
pub fn reduction_limit_valid(limit: usize) -> bool {
    limit > 0
}

/// Validates a declared decimal sum scale against `MAX_DECIMAL_PRECISION`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scale <= MAX_DECIMAL_PRECISION,
))]
pub fn decimal_sum_scale_valid(scale: u8) -> bool {
    scale <= MAX_DECIMAL_PRECISION
}

/// Checks whether a join expression or predicate may reference right-side columns under `shows_right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (shows_right || !has_right_column),
))]
pub fn right_column_allowed(shows_right: bool, has_right_column: bool) -> bool {
    shows_right || !has_right_column
}

/// Validates window side lengths and key/row alignment for `JoinReduction::window`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            left_keys_len <= SIDE_LIMIT
            && right_keys_len <= SIDE_LIMIT
            && left_keys_len == left_rows_len
            && right_keys_len == right_rows_len
        ),
))]
pub fn reduction_window_valid(
    left_keys_len: usize,
    right_keys_len: usize,
    left_rows_len: usize,
    right_rows_len: usize,
) -> bool {
    left_keys_len <= SIDE_LIMIT
        && right_keys_len <= SIDE_LIMIT
        && left_keys_len == left_rows_len
        && right_keys_len == right_rows_len
}

/// Decides what to fold when a candidate right partner satisfies `on_predicate`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        shows_right ==> (out is EmitPair),
        (!shows_right && is_first_match && left_alone_when_matched) ==> (out is EmitLeftAlone),
        (!shows_right && !(is_first_match && left_alone_when_matched)) ==> (out is Skip),
))]
pub fn on_match_emission(
    shows_right: bool,
    left_alone_when_matched: bool,
    is_first_match: bool,
) -> OnMatchEmit {
    if shows_right {
        OnMatchEmit::EmitPair
    } else if is_first_match && left_alone_when_matched {
        OnMatchEmit::EmitLeftAlone
    } else {
        OnMatchEmit::Skip
    }
}

/// Validates `JoinReduction::run` preconditions across side bounds and existence-join pagination.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            !has_on_predicate
            && left_len <= SIDE_LIMIT
            && partners_len <= SIDE_LIMIT
            && (shows_right || (before == 0usize && partners_len <= 1usize))
        ),
))]
pub fn run_window_valid(
    has_on_predicate: bool,
    shows_right: bool,
    left_len: usize,
    partners_len: usize,
    before: usize,
) -> bool {
    !has_on_predicate
        && left_len <= SIDE_LIMIT
        && partners_len <= SIDE_LIMIT
        && (shows_right || (before == 0 && partners_len <= 1))
}

/// Validates `JoinReduction::run_matched` side lengths and match-flag slice alignment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            left_len <= SIDE_LIMIT
            && partners_len <= SIDE_LIMIT
            && matched_len == left_len
        ),
))]
pub fn run_matched_window_valid(
    left_len: usize,
    partners_len: usize,
    matched_len: usize,
) -> bool {
    left_len <= SIDE_LIMIT && partners_len <= SIDE_LIMIT && matched_len == left_len
}

/// Whether an unmatched left row emits alone once its partner run ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ended && !matched && left_alone_unmatched),
))]
pub fn unmatched_emits_at_end(ended: bool, matched: bool, left_alone_unmatched: bool) -> bool {
    ended && !matched && left_alone_unmatched
}

/// Validates key count and row bound for `MaterializedRight::new`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (key_count >= 1usize && key_count <= MAX_JOIN_KEYS && row_count <= max_rows),
))]
pub fn materialized_keys_valid(key_count: usize, row_count: usize, max_rows: usize) -> bool {
    key_count >= 1 && key_count <= MAX_JOIN_KEYS && row_count <= max_rows
}

/// Advances sorted-key distinct count, current run length, and maximum key fanout by one non-null key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same_as_prev ==> (
            out.distinct == stats.distinct
            && (stats.run_len < u64::MAX ==> out.run_len == stats.run_len + 1u64)
            && (stats.run_len == u64::MAX ==> out.run_len == u64::MAX)
        ),
        !same_as_prev ==> (
            (stats.distinct < u64::MAX ==> out.distinct == stats.distinct + 1u64)
            && (stats.distinct == u64::MAX ==> out.distinct == u64::MAX)
            && out.run_len == 1u64
        ),
        out.max_fanout >= stats.max_fanout && out.max_fanout >= out.run_len,
        (out.run_len > stats.max_fanout) ==> out.max_fanout == out.run_len,
        (out.run_len <= stats.max_fanout) ==> out.max_fanout == stats.max_fanout,
))]
pub fn step_key_run(same_as_prev: bool, stats: KeyRunStats) -> KeyRunStats {
    let next_distinct = if same_as_prev {
        stats.distinct
    } else if stats.distinct < u64::MAX {
        stats.distinct + 1
    } else {
        u64::MAX
    };
    let next_run = if same_as_prev {
        if stats.run_len < u64::MAX {
            stats.run_len + 1
        } else {
            u64::MAX
        }
    } else {
        1
    };
    let next_max = if next_run > stats.max_fanout {
        next_run
    } else {
        stats.max_fanout
    };
    KeyRunStats {
        distinct: next_distinct,
        run_len: next_run,
        max_fanout: next_max,
    }
}

/// Validates window size, page limit, and key alignment for `MaterializedRight::page_pairs_filtered`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            left_rows_len <= SIDE_LIMIT
            && limit >= 1usize
            && limit <= SIDE_LIMIT
            && (unkeyed || left_keys_len == left_rows_len)
        ),
))]
pub fn materialized_page_valid(
    unkeyed: bool,
    left_keys_len: usize,
    left_rows_len: usize,
    limit: usize,
) -> bool {
    left_rows_len <= SIDE_LIMIT
        && limit >= 1
        && limit <= SIDE_LIMIT
        && (unkeyed || left_keys_len == left_rows_len)
}

/// Validates left window alignment for `MaterializedRight::fold_into`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_rows_len <= SIDE_LIMIT && (unkeyed || left_keys_len == left_rows_len)),
))]
pub fn materialized_fold_valid(
    unkeyed: bool,
    left_keys_len: usize,
    left_rows_len: usize,
) -> bool {
    left_rows_len <= SIDE_LIMIT && (unkeyed || left_keys_len == left_rows_len)
}

/// Whether the current chunk of length `chunk_len` starting at `before` reaches the end of a `total_len` run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before <= total_len && chunk_len == total_len - before),
))]
pub fn chunk_reaches_end(before: usize, chunk_len: usize, total_len: usize) -> bool {
    before <= total_len && chunk_len == total_len - before
}

/// Validates composite key prefix width against a key length and batch/run side limits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            width >= 1usize
            && width <= key_len
            && keys_len == rows_len
            && keys_len <= SIDE_LIMIT
        ),
))]
pub fn composite_window_valid(
    width: usize,
    key_len: usize,
    keys_len: usize,
    rows_len: usize,
) -> bool {
    width >= 1 && width <= key_len && keys_len == rows_len && keys_len <= SIDE_LIMIT
}

/// Whether a composite run has finished after inspecting `end` of `keys_len` keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (done || end < keys_len),
))]
pub fn composite_run_finished(done: bool, end: usize, keys_len: usize) -> bool {
    done || end < keys_len
}

/// Whether a typed sum measure admits a row value (nulls and untyped measures always pass).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_typed_sum || value_is_null || type_matches),
))]
pub fn measure_value_admitted(is_typed_sum: bool, value_is_null: bool, type_matches: bool) -> bool {
    !is_typed_sum || value_is_null || type_matches
}
