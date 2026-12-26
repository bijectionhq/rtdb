//! Pure verified decision steps and state machines for `query-operators::sort::batches`.
//!
//! Covers top-K retention sizing, block/tail spill triggers, retained-block pruning,
//! semantic page row counting, k-way merge scratch and batch sizing, offset skipping/slicing,
//! block/run capacity reservations, run advancement, and semantic span slicing.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/query-operators` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action for applying a remaining `OFFSET` to one emitted sorted batch.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OffsetBatchStep {
    Skip { remaining_offset: u64 },
    EmitAll,
    SliceFrom { start: usize },
}

/// Transition of a ready spill run after consuming its head row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RunAdvanceStep {
    Drained,
    NextRow(usize),
}

/// Result of slicing a batch into a semantic page window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SemanticSlice {
    pub count: usize,
    pub next_offset: usize,
    pub has_pending: bool,
}

/// Computes the retained-row threshold for bounded top-K pruning, or `None` when disabled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (limit == 0 || limit > top_k_rows) ==> (out is None),
        out matches Some(cap) ==> cap as int == (
            if limit * 2 > usize::MAX { usize::MAX as int }
            else if limit * 2 > batch_rows { limit * 2 }
            else { batch_rows as int }
        ),
        (limit != 0 && limit <= top_k_rows) ==> (
            out matches Some(r)
            && r >= batch_rows
            && (limit as int * 2 <= usize::MAX as int ==> r as int >= limit as int * 2)
            && (limit as int * 2 > usize::MAX as int ==> r == usize::MAX)
        ),
))]
pub(crate) fn top_k_retained_rows(
    limit: usize,
    top_k_rows: usize,
    batch_rows: usize,
) -> Option<usize> {
    if limit == 0 || limit > top_k_rows {
        return None;
    }
    let doubled = match limit.checked_mul(2) {
        Some(v) => v,
        None => usize::MAX,
    };
    if doubled >= batch_rows {
        Some(doubled)
    } else {
        Some(batch_rows)
    }
}

/// Whether the direct `TopKHeap` fast path may be constructed for this sort.
/// Even `Some(0)` requests page preservation before the first batch is counted.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (semantic_page_rows is None && retained_rows is Some && consistent),
))]
pub(crate) fn top_k_heap_eligible(
    semantic_page_rows: Option<usize>,
    retained_rows: Option<usize>,
    consistent: bool,
) -> bool {
    semantic_page_rows.is_none() && retained_rows.is_some() && consistent
}

/// Whether the current in-memory sort block must spill before appending the next batch.
#[cfg_attr(verus_keep_ghost, verus_spec(spill =>
    ensures
        spill <==> (
            !in_memory
            && block_non_empty
            && (projected_bytes > memory_limit
                || ((!has_retained_rows || !consistent) && next_rows > block_rows))
        ),
))]
pub(crate) fn should_spill_block(
    in_memory: bool,
    block_non_empty: bool,
    projected_bytes: usize,
    memory_limit: usize,
    has_retained_rows: bool,
    consistent: bool,
    next_rows: usize,
    block_rows: usize,
) -> bool {
    !in_memory
        && block_non_empty
        && (projected_bytes > memory_limit
            || ((!has_retained_rows || !consistent) && next_rows > block_rows))
}

/// A full retained prefix can consult the unread suffix only while this block holds every run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if spilled_runs == 0 && semantic_page_rows is None && retained_rows is Some && block_len >= limit {
        Some(input)
    } else { None },
))]
pub(crate) fn block_bound_source<T>(
    input: T,
    spilled_runs: usize,
    semantic_page_rows: Option<usize>,
    retained_rows: Option<usize>,
    block_len: usize,
    limit: usize,
) -> Option<T> {
    if spilled_runs == 0 && semantic_page_rows.is_none() && retained_rows.is_some() && block_len >= limit {
        Some(input)
    } else {
        None
    }
}

/// Whether the accumulated block should be ordered and pruned to `limit` rows now.
#[cfg_attr(verus_keep_ghost, verus_spec(prune =>
    ensures prune == match retained_rows {
        Some(cap) => consistent && (has_remaining || block_len >= cap),
        None => false,
    },
))]
pub(crate) fn should_prune_retained_block(
    retained_rows: Option<usize>,
    has_remaining: bool,
    block_len: usize,
    consistent: bool,
) -> bool {
    match retained_rows {
        Some(cap) => (has_remaining || block_len >= cap) && consistent,
        None => false,
    }
}

/// A batch belongs entirely to one logical run, even if it takes the run past its target.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct SemanticRows {
    pub total: usize,
    pub completed: usize,
    pub tail: usize,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        page_rows is None ==> out == Some(before),
        page_rows is Some ==> (out is Some <==> (
            before.total + len <= usize::MAX && before.tail + len <= usize::MAX
            && (before.tail + len <= block_rows || before.completed < usize::MAX)
        )),
        page_rows is Some ==> (out matches Some(after) ==> (
            after.total == before.total + len
            && (if before.tail + len > block_rows {
                after.completed == before.completed + 1 && after.tail == 0
            } else {
                after.completed == before.completed && after.tail == before.tail + len
            })
        )),
))]
pub(crate) fn track_semantic_batch(
    page_rows: Option<usize>, before: SemanticRows, len: usize, block_rows: usize,
) -> Option<SemanticRows> {
    if page_rows.is_none() { return Some(before); }
    let Some(total) = before.total.checked_add(len) else { return None };
    let Some(tail) = before.tail.checked_add(len) else { return None };
    if tail > block_rows {
        let Some(completed) = before.completed.checked_add(1) else { return None };
        Some(SemanticRows { total, completed, tail: 0 })
    } else {
        Some(SemanticRows { total, completed: before.completed, tail })
    }
}

/// Count a nonempty tail as the last run without incrementing a full counter.
#[cfg_attr(verus_keep_ghost, verus_spec(rows =>
    requires block_rows < usize::MAX,
    ensures rows == if runs.completed + (if runs.tail != 0 { 1int } else { 0int }) > 1 {
        block_rows + 1
    } else { runs.total as int },
))]
pub(crate) fn semantic_page_row_count(runs: SemanticRows, block_rows: usize) -> usize {
    if runs.completed > 1 || (runs.completed == 1 && runs.tail != 0) {
        block_rows + 1
    } else {
        runs.total
    }
}

/// Whether the final block must spill before merging because it exceeds `memory_limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(spill =>
    ensures
        spill <==> (!in_memory && block_non_empty && tail_bytes > memory_limit),
))]
pub(crate) fn should_spill_tail(
    in_memory: bool,
    block_non_empty: bool,
    tail_bytes: usize,
    memory_limit: usize,
) -> bool {
    !in_memory && block_non_empty && tail_bytes > memory_limit
}

/// Computes the saturating scratch bytes `batch_rows * 64 + 8192` reserved by k-way merge.
#[cfg_attr(verus_keep_ghost, verus_spec(bytes =>
    ensures
        (batch_rows as int * 64 + 8192 <= usize::MAX as int)
            ==> (bytes as int == batch_rows as int * 64 + 8192),
        (batch_rows as int * 64 + 8192 > usize::MAX as int)
            ==> (bytes == usize::MAX),
))]
pub(crate) fn merge_scratch_bytes(batch_rows: usize) -> usize {
    let scaled = match batch_rows.checked_mul(64) {
        Some(v) => v,
        None => usize::MAX,
    };
    match scaled.checked_add(8192) {
        Some(v) => v,
        None => usize::MAX,
    }
}

/// Computes the target row count for one k-way merge output page, clamped by `remaining`.
#[cfg_attr(verus_keep_ghost, verus_spec(size =>
    ensures
        size <= batch_rows,
        (size as u64) <= remaining,
        ((batch_rows as u64) <= remaining) ==> (size == batch_rows),
        (remaining < (batch_rows as u64)) ==> ((size as u64) == remaining),
))]
pub(crate) fn merge_batch_size(batch_rows: usize, remaining: u64) -> usize {
    if remaining >= batch_rows as u64 {
        batch_rows
    } else {
        remaining as usize
    }
}

/// Computes how `offset` consumes or slices an emitted sorted batch of `batch_len` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (offset >= batch_len as u64) ==> (step == OffsetBatchStep::Skip { remaining_offset: (offset - batch_len as u64) as u64 }),
        (offset == 0 && batch_len > 0) ==> (step is EmitAll),
        (offset > 0 && offset < batch_len as u64) ==> (
            step matches OffsetBatchStep::SliceFrom { start }
            && start as u64 == offset
            && start > 0
            && start < batch_len
        ),
))]
pub(crate) fn offset_batch_step(offset: u64, batch_len: usize) -> OffsetBatchStep {
    if offset >= batch_len as u64 {
        OffsetBatchStep::Skip { remaining_offset: offset - batch_len as u64 }
    } else if offset == 0 {
        OffsetBatchStep::EmitAll
    } else {
        OffsetBatchStep::SliceFrom { start: offset as usize }
    }
}

/// Computes `batch_len * (pos_size + usize_size) + 256`, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == batch_len as int * (pos_size as int + usize_size as int) + 256),
        out is None ==> (batch_len as int * (pos_size as int + usize_size as int) + 256 > usize::MAX as int),
))]
pub(crate) fn block_append_scratch_bytes(
    batch_len: usize,
    pos_size: usize,
    usize_size: usize,
) -> Option<usize> {
    let per_row = match pos_size.checked_add(usize_size) {
        Some(v) => v,
        None => {
            if batch_len == 0 {
                return Some(256);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(batch_len as int * (pos_size as int + usize_size as int) + 256 > usize::MAX as int)
                    by (nonlinear_arith)
                    requires
                        batch_len >= 1usize,
                        pos_size as int + usize_size as int > usize::MAX as int;
            }
            return None;
        }
    };
    let rows = match batch_len.checked_mul(per_row) {
        Some(v) => v,
        None => return None,
    };
    rows.checked_add(256)
}

/// Returns the number of rows `min(order_len, maximum)` emitted by `MemoryRun::next`.
#[cfg_attr(verus_keep_ghost, verus_spec(count =>
    ensures
        count <= order_len,
        count <= maximum,
        (order_len <= maximum) ==> (count == order_len),
        (maximum < order_len) ==> (count == maximum),
))]
pub(crate) fn memory_run_next_count(order_len: usize, maximum: usize) -> usize {
    if order_len <= maximum {
        order_len
    } else {
        maximum
    }
}

/// Computes the next capacity `max(current_len * 2, 8)` and reservation `capacity * 256 + 256` for `Runs`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((cap, bytes)) ==> (
            cap >= 8usize
            && cap as int >= current_len as int * 2
            && bytes as int == cap as int * 256 + 256
        ),
        out is None ==> (
            (current_len as int * 2 > usize::MAX as int)
            || ((if current_len as int * 2 >= 8 { current_len as int * 2 } else { 8 }) * 256 + 256 > usize::MAX as int)
        ),
))]
pub(crate) fn runs_next_capacity_bytes(current_len: usize) -> Option<(usize, usize)> {
    let doubled = match current_len.checked_mul(2) {
        Some(v) => v,
        None => return None,
    };
    let capacity = if doubled >= 8 { doubled } else { 8 };
    let scaled = match capacity.checked_mul(256) {
        Some(v) => v,
        None => return None,
    };
    let bytes = match scaled.checked_add(256) {
        Some(v) => v,
        None => return None,
    };
    Some((capacity, bytes))
}

/// Advances a ready spill run's row cursor from `row` within a batch of `batch_len` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    requires
        row < batch_len,
    ensures
        (row + 1 == batch_len) ==> (step is Drained),
        (row + 1 < batch_len) ==> (step == RunAdvanceStep::NextRow((row + 1) as usize)),
))]
pub(crate) fn run_advance_next_row(row: usize, batch_len: usize) -> RunAdvanceStep {
    let next_row = row + 1;
    if next_row == batch_len {
        RunAdvanceStep::Drained
    } else {
        RunAdvanceStep::NextRow(next_row)
    }
}

/// Slices a spilled batch from `offset` to fill up to `limit - rows` rows in a semantic page.
#[cfg_attr(verus_keep_ghost, verus_spec(slice =>
    requires
        offset <= batch_len,
        rows < limit,
    ensures
        slice.count <= batch_len - offset,
        slice.count <= limit - rows,
        slice.count == batch_len - offset || slice.count == limit - rows,
        slice.next_offset == offset + slice.count,
        slice.next_offset <= batch_len,
        slice.has_pending <==> (slice.next_offset < batch_len),
))]
pub(crate) fn semantic_slice_step(
    offset: usize,
    batch_len: usize,
    rows: usize,
    limit: usize,
) -> SemanticSlice {
    let avail = batch_len - offset;
    let need = limit - rows;
    let count = if avail <= need { avail } else { need };
    let next_offset = offset + count;
    SemanticSlice {
        count,
        next_offset,
        has_pending: next_offset < batch_len,
    }
}

/// Computes `next_sources_len * 256 + 256` bytes to cover semantic page source metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == next_sources_len as int * 256 + 256),
        out is None ==> (next_sources_len as int * 256 + 256 > usize::MAX as int),
))]
pub(crate) fn semantic_source_cover_bytes(next_sources_len: usize) -> Option<usize> {
    let scaled = match next_sources_len.checked_mul(256) {
        Some(v) => v,
        None => return None,
    };
    scaled.checked_add(256)
}
