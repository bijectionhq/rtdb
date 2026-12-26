//! Pure verified decision steps and state machines for `typed::query::window`.
//!
//! Covers `WindowSpec` validation, cursor width and page-size checks, admission
//! release clamping and finish settlement deltas, input-row width checks, partition
//! bound checks, monotonic row-total accounting, `i64` rank bounds, last-entry
//! partition ownership, and declarative window physical-plan selection.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/typed` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Validation verdict for `WindowSpec::check`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WindowSpecVerdict {
    Valid,
    TooManyPartitions,
    TooManyOrders,
    EmptyOutputNames,
    ZeroMaxOutputRows,
    ZeroRankLimit,
}

/// Checked outcome of adding `add` rows against `max_output_rows`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RowTotalOutcome {
    WithinBound(u64),
    OverBound,
    Overflow,
}

/// Fallback physical strategy for a partitioned window when streaming index is rejected.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WindowFallbackKind {
    TopKPerPartition,
    MaterializedSort,
}

/// Declarative physical strategy decision for `plan_window_with_receipt`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WindowSeekDecision {
    StreamingIndex { null_phase_after: bool },
    RejectDisclosure,
    RejectShape,
    RejectFallible,
    RejectEagerBound,
    RejectMissingIndex,
    RejectOrder,
}

/// Validates arity caps, non-empty output names, positive output bound, and non-zero rank limit.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    ensures
        (partitions > max_partitions) ==> (verdict is TooManyPartitions),
        (partitions <= max_partitions && orders > max_orders) ==> (verdict is TooManyOrders),
        (partitions <= max_partitions && orders <= max_orders && output_names == 0) ==> (verdict is EmptyOutputNames),
        (partitions <= max_partitions && orders <= max_orders && output_names > 0 && max_output_rows == 0)
            ==> (verdict is ZeroMaxOutputRows),
        (partitions <= max_partitions && orders <= max_orders && output_names > 0 && max_output_rows > 0 && rank_limit == Some(0u32))
            ==> (verdict is ZeroRankLimit),
        (partitions <= max_partitions && orders <= max_orders && output_names > 0 && max_output_rows > 0 && rank_limit != Some(0u32))
            ==> (verdict is Valid),
))]
pub(crate) fn window_spec_verdict(
    partitions: usize,
    orders: usize,
    output_names: usize,
    max_output_rows: usize,
    rank_limit: Option<u32>,
    max_partitions: usize,
    max_orders: usize,
) -> WindowSpecVerdict {
    if partitions > max_partitions {
        WindowSpecVerdict::TooManyPartitions
    } else if orders > max_orders {
        WindowSpecVerdict::TooManyOrders
    } else if output_names == 0 {
        WindowSpecVerdict::EmptyOutputNames
    } else if max_output_rows == 0 {
        WindowSpecVerdict::ZeroMaxOutputRows
    } else if matches!(rank_limit, Some(0)) {
        WindowSpecVerdict::ZeroRankLimit
    } else {
        WindowSpecVerdict::Valid
    }
}

/// Checks that a requested window page size is at least 1.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (size > 0),
))]
pub(crate) fn window_page_size_valid(size: usize) -> bool {
    size > 0
}

/// Checks that a `WindowCursor` matches the partition, order, and row arities of `WindowedRows`.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches <==> (pk_len == pk_arity && ok_len == ok_arity && row_len == row_arity),
))]
pub(crate) fn window_cursor_widths_match(
    pk_len: usize,
    pk_arity: usize,
    ok_len: usize,
    ok_arity: usize,
    row_len: usize,
    row_arity: usize,
) -> bool {
    pk_len == pk_arity && ok_len == ok_arity && row_len == row_arity
}

/// Clamps a byte release `delta` to `held`, returning `(released, next_held)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <= delta,
        out.0 <= held,
        out.0 == if delta <= held { delta } else { held },
        out.1 + out.0 == held,
))]
pub(crate) fn window_release_clamped(delta: u64, held: u64) -> (u64, u64) {
    let actual = if delta <= held { delta } else { held };
    (actual, held - actual)
}

/// Checks whether an incoming window row matches the declared output column width.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (row_len == expected),
))]
pub(crate) fn window_input_row_width_valid(row_len: usize, expected: usize) -> bool {
    row_len == expected
}

/// Whether creating another partition would exceed `max_output_rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(reached =>
    ensures
        reached <==> (partition_count >= max_output_rows),
))]
pub(crate) fn window_partition_limit_reached(
    partition_count: usize,
    max_output_rows: usize,
) -> bool {
    partition_count >= max_output_rows
}

/// Checked row-total step `current + add` against `max_output_rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches RowTotalOutcome::WithinBound(next) ==> (
            next as int == current as int + add as int
            && next <= max_output_rows as u64
        ),
        out is OverBound ==> (
            current as int + add as int <= u64::MAX as int
            && current as int + add as int > max_output_rows as int
        ),
        out is Overflow ==> (current as int + add as int > u64::MAX as int),
))]
pub(crate) fn window_row_total_step(
    current: u64,
    add: u64,
    max_output_rows: usize,
) -> RowTotalOutcome {
    let next = match current.checked_add(add) {
        Some(v) => v,
        None => return RowTotalOutcome::Overflow,
    };
    if next > max_output_rows as u64 {
        RowTotalOutcome::OverBound
    } else {
        RowTotalOutcome::WithinBound(next)
    }
}

/// Checked addition for peer multiplicity or partition kept-copy counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> (next >= current && next as int == current as int + copies as int),
        out is None ==> (current as int + copies as int > u64::MAX as int),
))]
pub(crate) fn window_checked_add_copies(current: u64, copies: u64) -> Option<u64> {
    current.checked_add(copies)
}

/// Checks whether a finalized total row count fits in signed `i64` competition ranks.
#[cfg_attr(verus_keep_ghost, verus_spec(fits =>
    ensures
        fits <==> (total_rows <= i64::MAX as u64),
))]
pub(crate) fn window_total_fits_i64(total_rows: u64) -> bool {
    total_rows <= i64::MAX as u64
}

/// Computes `(to_charge, to_release)` to settle `held` bytes to `final_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (final_bytes > held) ==> (out.0 == final_bytes - held && out.1 == 0u64),
        (final_bytes <= held) ==> (out.0 == 0u64 && out.1 == held - final_bytes),
        held as int + out.0 as int - out.1 as int == final_bytes as int,
))]
pub(crate) fn window_finish_settlement(held: u64, final_bytes: u64) -> (u64, u64) {
    if final_bytes > held {
        (final_bytes - held, 0)
    } else {
        (0, held - final_bytes)
    }
}

/// Whether `idx` is the final distinct entry in a partition of `total` entries (so `partition_key` may be moved).
#[cfg_attr(verus_keep_ghost, verus_spec(is_last =>
    ensures
        is_last <==> (idx < total && idx + 1 == total),
))]
pub(crate) fn window_is_last_partition_entry(idx: usize, total: usize) -> bool {
    idx < total && idx + 1 == total
}

/// Selects the fallback physical strategy (`TopKPerPartition` vs `MaterializedSort`).
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        (is_deduplicate || has_per_partition_limit) ==> (kind is TopKPerPartition),
        (!is_deduplicate && !has_per_partition_limit) ==> (kind is MaterializedSort),
))]
pub(crate) fn window_fallback_kind(
    is_deduplicate: bool,
    has_per_partition_limit: bool,
) -> WindowFallbackKind {
    if is_deduplicate || has_per_partition_limit {
        WindowFallbackKind::TopKPerPartition
    } else {
        WindowFallbackKind::MaterializedSort
    }
}

/// Declarative physical strategy decision for `plan_window_with_receipt`.
#[cfg_attr(verus_keep_ghost, verus_spec(decision =>
    ensures
        !ordered_seek_allowed ==> (decision is RejectDisclosure),
        (ordered_seek_allowed && (!has_lead_partition || has_any_of)) ==> (decision is RejectShape),
        (ordered_seek_allowed && has_lead_partition && !has_any_of && has_fallible_eval)
            ==> (decision is RejectFallible),
        (ordered_seek_allowed && has_lead_partition && !has_any_of && !has_fallible_eval && require_eager_bound)
            ==> (decision is RejectEagerBound),
        (ordered_seek_allowed && has_lead_partition && !has_any_of && !has_fallible_eval && !require_eager_bound && !has_index_lead)
            ==> (decision is RejectMissingIndex),
        (ordered_seek_allowed && has_lead_partition && !has_any_of && !has_fallible_eval && !require_eager_bound && has_index_lead && (!lead_order_preserving || !lead_name_matches))
            ==> (decision is RejectOrder),
        (ordered_seek_allowed && has_lead_partition && !has_any_of && !has_fallible_eval && !require_eager_bound && has_index_lead && lead_order_preserving && lead_name_matches)
            ==> (decision == WindowSeekDecision::StreamingIndex { null_phase_after: lead_nullable && !lead_excludes_null }),
))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn window_seek_decision(
    ordered_seek_allowed: bool,
    has_lead_partition: bool,
    has_any_of: bool,
    has_fallible_eval: bool,
    require_eager_bound: bool,
    has_index_lead: bool,
    lead_order_preserving: bool,
    lead_name_matches: bool,
    lead_nullable: bool,
    lead_excludes_null: bool,
) -> WindowSeekDecision {
    if !ordered_seek_allowed {
        WindowSeekDecision::RejectDisclosure
    } else if !has_lead_partition || has_any_of {
        WindowSeekDecision::RejectShape
    } else if has_fallible_eval {
        WindowSeekDecision::RejectFallible
    } else if require_eager_bound {
        WindowSeekDecision::RejectEagerBound
    } else if !has_index_lead {
        WindowSeekDecision::RejectMissingIndex
    } else if !lead_order_preserving || !lead_name_matches {
        WindowSeekDecision::RejectOrder
    } else {
        WindowSeekDecision::StreamingIndex {
            null_phase_after: lead_nullable && !lead_excludes_null,
        }
    }
}
