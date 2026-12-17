//! Bounded `O(N log K)` Top-K max-heap for `ORDER BY ... LIMIT K [OFFSET O]`.
//!
//! Maintains at most `K = offset + fetch` surviving rows in a binary max-heap
//! over incoming Arrow `ColumnBatch`es using direct primitive key comparators
//! (`Int64`, `Int32`, `Float64`, `Float32`, `Boolean`, `Utf8`, `Binary`,
//! `FixedSizeBinary`, zoned `Timestamp`) with exact `NULLS FIRST`/`NULLS LAST`,
//! `ASC`/`DESC`, `TotalF64` float ordering, and arrival-order stability on ties.
//!
//! Incoming rows worse than or tied with the heap root are rejected in `O(1)`
//! without retaining their source batch; evicted batches whose refcount reaches
//! zero are dropped immediately. Source slots are bounded by K plus one incoming
//! batch. Retained payload bytes depend on batch size and compacted row width.

use std::cmp::Ordering;
use std::mem::size_of;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int32Array, Int64Array, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{
    BatchWork, Column, ColumnBatch,
    gather::{GatherCustody, gather_rows},
};
use rtdb_value::{
    error::Result,
    float_order::f64_key,
    logical::{LogicalType, ScalarType, TimeUnit},
    order::{Direction, OrderBound, OrderKey, TotalF64},
    id::Iid,
    value::Value,
    zone::ZoneId,
};

use crate::BatchShape;
use crate::morsel::{MorselConfig, MorselOutcome, ScopedMorselWork, run_morsel_workers};
use crate::reduction::without_nullability;
use crate::sort::{SortPlan, bound_cutoff, sort_size_error};

use super::batches::{MemoryRun, Source, is_bound_comparable_type, key_bound};

#[derive(Clone, Copy, PartialEq, Eq)]
enum TopKKeySpec {
    I64,
    I32,
    F64,
    F32,
    Bool,
    Utf8,
    Binary,
    FixedSizeBinary,
    Timestamp(TimeUnit),
}

impl TopKKeySpec {
    fn from_logical(ty: &LogicalType) -> Option<Self> {
        match without_nullability(ty) {
            LogicalType::Scalar(ScalarType::I64) => Some(Self::I64),
            LogicalType::Scalar(ScalarType::I32) => Some(Self::I32),
            LogicalType::Scalar(ScalarType::F64) => Some(Self::F64),
            LogicalType::Scalar(ScalarType::F32) => Some(Self::F32),
            LogicalType::Scalar(ScalarType::Bool) => Some(Self::Bool),
            LogicalType::Scalar(ScalarType::Utf8) => Some(Self::Utf8),
            LogicalType::Scalar(ScalarType::Binary) => Some(Self::Binary),
            LogicalType::Scalar(ScalarType::FixedSizeBinary(_)) => Some(Self::FixedSizeBinary),
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(_) }) => {
                Some(Self::Timestamp(*unit))
            }
            _ => None,
        }
    }

    fn is_exact_inline(self) -> bool {
        matches!(
            self,
            Self::I64 | Self::I32 | Self::F64 | Self::F32 | Self::Bool | Self::Timestamp(_)
        )
    }
}

#[derive(Clone, Copy)]
struct KeyDir {
    spec: TopKKeySpec,
    descending: bool,
    nulls_first: bool,
}

#[derive(Clone, Copy)]
enum BoundCol<'a> {
    AllNull,
    I64(&'a [i64], Option<&'a NullBuffer>),
    I32(&'a [i32], Option<&'a NullBuffer>),
    F64(&'a [f64], Option<&'a NullBuffer>),
    F32(&'a [f32], Option<&'a NullBuffer>),
    Bool(&'a BooleanArray),
    Utf8(&'a StringArray),
    Binary(&'a BinaryArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
}

impl<'a> BoundCol<'a> {
    fn bind(col: &'a Column, len: usize, spec: TopKKeySpec) -> Option<Self> {
        let Column::Arrow { array, field, logical } = col else {
            return None;
        };
        if array.len() != len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
            return None;
        }
        if logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing)) {
            return None;
        }
        if array.data_type() == &DataType::Null {
            return Some(Self::AllNull);
        }
        match spec {
            TopKKeySpec::I64 => {
                if array.data_type() != &DataType::Int64 {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::I64) {
                    return None;
                }
                let arr = array.as_any().downcast_ref::<Int64Array>()?;
                Some(Self::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
            }
            TopKKeySpec::I32 => {
                if array.data_type() != &DataType::Int32 {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::I32) {
                    return None;
                }
                let arr = array.as_any().downcast_ref::<Int32Array>()?;
                Some(Self::I32(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
            }
            TopKKeySpec::F64 => {
                if array.data_type() != &DataType::Float64 {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::F64) {
                    return None;
                }
                let arr = array.as_any().downcast_ref::<Float64Array>()?;
                Some(Self::F64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
            }
            TopKKeySpec::F32 => {
                if array.data_type() != &DataType::Float32 {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::F32) {
                    return None;
                }
                let arr = array.as_any().downcast_ref::<Float32Array>()?;
                Some(Self::F32(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
            }
            TopKKeySpec::Bool => {
                if array.data_type() != &DataType::Boolean {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::Bool) {
                    return None;
                }
                Some(Self::Bool(array.as_any().downcast_ref::<BooleanArray>()?))
            }
            TopKKeySpec::Utf8 => {
                if array.data_type() != &DataType::Utf8 {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::Utf8) {
                    return None;
                }
                Some(Self::Utf8(array.as_any().downcast_ref::<StringArray>()?))
            }
            TopKKeySpec::Binary => {
                if array.data_type() != &DataType::Binary {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::Binary) {
                    return None;
                }
                Some(Self::Binary(array.as_any().downcast_ref::<BinaryArray>()?))
            }
            TopKKeySpec::FixedSizeBinary => {
                if !matches!(array.data_type(), DataType::FixedSizeBinary(_)) {
                    return None;
                }
                if let Some(l) = logical
                    && !matches!(without_nullability(l), LogicalType::Scalar(ScalarType::FixedSizeBinary(_)))
                {
                    return None;
                }
                Some(Self::FixedSizeBinary(array.as_any().downcast_ref::<FixedSizeBinaryArray>()?))
            }
            TopKKeySpec::Timestamp(unit) => {
                let expected = match unit {
                    TimeUnit::Second => ArrowTimeUnit::Second,
                    TimeUnit::Millisecond => ArrowTimeUnit::Millisecond,
                    TimeUnit::Microsecond => ArrowTimeUnit::Microsecond,
                    TimeUnit::Nanosecond => ArrowTimeUnit::Nanosecond,
                };
                match array.data_type() {
                    DataType::Timestamp(u, Some(_)) if *u == expected => {}
                    _ => return None,
                }
                if let Some(l) = logical {
                    match without_nullability(l) {
                        LogicalType::Scalar(ScalarType::Timestamp { unit: lu, timezone: Some(_) })
                            if *lu == unit => {}
                        _ => return None,
                    }
                }
                match unit {
                    TimeUnit::Second => {
                        let arr = array.as_any().downcast_ref::<TimestampSecondArray>()?;
                        Some(Self::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
                    }
                    TimeUnit::Millisecond => {
                        let arr = array.as_any().downcast_ref::<TimestampMillisecondArray>()?;
                        Some(Self::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
                    }
                    TimeUnit::Microsecond => {
                        let arr = array.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
                        Some(Self::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
                    }
                    TimeUnit::Nanosecond => {
                        let arr = array.as_any().downcast_ref::<TimestampNanosecondArray>()?;
                        Some(Self::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
                    }
                }
            }
        }
    }

    #[inline]
    fn inline_key(self, row: usize) -> (bool, u64) {
        match self {
            Self::AllNull => (false, 0),
            Self::I64(vals, nulls) => {
                if nulls.is_some_and(|n| !n.is_valid(row)) {
                    (false, 0)
                } else {
                    (true, (vals[row] as u64) ^ (1u64 << 63))
                }
            }
            Self::I32(vals, nulls) => {
                if nulls.is_some_and(|n| !n.is_valid(row)) {
                    (false, 0)
                } else {
                    (true, (i64::from(vals[row]) as u64) ^ (1u64 << 63))
                }
            }
            Self::F64(vals, nulls) => {
                if nulls.is_some_and(|n| !n.is_valid(row)) {
                    (false, 0)
                } else {
                    (true, f64_key(TotalF64::new(vals[row]).get()))
                }
            }
            Self::F32(vals, nulls) => {
                if nulls.is_some_and(|n| !n.is_valid(row)) {
                    (false, 0)
                } else {
                    (true, f64_key(TotalF64::new(f64::from(vals[row])).get()))
                }
            }
            Self::Bool(arr) => {
                if arr.is_null(row) {
                    (false, 0)
                } else {
                    (true, u64::from(arr.value(row)))
                }
            }
            Self::Utf8(arr) => {
                if arr.is_null(row) {
                    (false, 0)
                } else {
                    (true, prefix_u64(arr.value(row).as_bytes()))
                }
            }
            Self::Binary(arr) => {
                if arr.is_null(row) {
                    (false, 0)
                } else {
                    (true, prefix_u64(arr.value(row)))
                }
            }
            Self::FixedSizeBinary(arr) => {
                if arr.is_null(row) {
                    (false, 0)
                } else {
                    (true, prefix_u64(arr.value(row)))
                }
            }
        }
    }

    #[inline]
    fn bytes_at(self, row: usize) -> Option<&'a [u8]> {
        match self {
            Self::AllNull => None,
            Self::Utf8(arr) => (!arr.is_null(row)).then(|| arr.value(row).as_bytes()),
            Self::Binary(arr) => (!arr.is_null(row)).then(|| arr.value(row)),
            Self::FixedSizeBinary(arr) => (!arr.is_null(row)).then(|| arr.value(row)),
            _ => unreachable!("bytes_at only called for byte columns"),
        }
    }
}

#[inline]
fn prefix_u64(bytes: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = bytes.len().min(8);
    buf[..n].copy_from_slice(&bytes[..n]);
    u64::from_be_bytes(buf)
}

#[inline]
fn compare_null_and_u64(
    a_valid: bool,
    a_key: u64,
    b_valid: bool,
    b_key: u64,
    descending: bool,
    nulls_first: bool,
) -> Ordering {
    match (a_valid, b_valid) {
        (false, false) => Ordering::Equal,
        (false, true) => if nulls_first { Ordering::Less } else { Ordering::Greater },
        (true, false) => if nulls_first { Ordering::Greater } else { Ordering::Less },
        (true, true) => {
            let ord = a_key.cmp(&b_key);
            if descending { ord.reverse() } else { ord }
        }
    }
}

#[inline]
fn compare_col_cells(
    left: BoundCol<'_>,
    lrow: usize,
    right: BoundCol<'_>,
    rrow: usize,
    dir: KeyDir,
) -> Ordering {
    if dir.spec.is_exact_inline() {
        let (lv, lk) = left.inline_key(lrow);
        let (rv, rk) = right.inline_key(rrow);
        compare_null_and_u64(lv, lk, rv, rk, dir.descending, dir.nulls_first)
    } else {
        match (left.bytes_at(lrow), right.bytes_at(rrow)) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => if dir.nulls_first { Ordering::Less } else { Ordering::Greater },
            (Some(_), None) => if dir.nulls_first { Ordering::Greater } else { Ordering::Less },
            (Some(a), Some(b)) => {
                let ord = a.cmp(b);
                if dir.descending { ord.reverse() } else { ord }
            }
        }
    }
}

#[derive(Clone, Copy)]
struct LocalItem {
    row: u32,
    seq: u64,
    primary_valid: bool,
    primary_key: u64,
}

#[inline]
fn compare_local_items(
    a: LocalItem,
    b: LocalItem,
    dirs: &[KeyDir],
    cols: &[BoundCol<'_>],
) -> Ordering {
    let primary_dir = dirs[0];
    let p_ord = compare_null_and_u64(
        a.primary_valid,
        a.primary_key,
        b.primary_valid,
        b.primary_key,
        primary_dir.descending,
        primary_dir.nulls_first,
    );
    if p_ord != Ordering::Equal {
        return p_ord;
    }
    let start_key = usize::from(primary_dir.spec.is_exact_inline());
    for key_idx in start_key..dirs.len() {
        let ord = compare_col_cells(cols[key_idx], a.row as usize, cols[key_idx], b.row as usize, dirs[key_idx]);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.seq.cmp(&b.seq)
}

fn local_sift_up(heap: &mut [LocalItem], mut pos: usize, dirs: &[KeyDir], cols: &[BoundCol<'_>]) {
    while pos > 0 {
        let parent = (pos - 1) >> 1;
        if compare_local_items(heap[pos], heap[parent], dirs, cols) == Ordering::Greater {
            heap.swap(pos, parent);
            pos = parent;
        } else {
            break;
        }
    }
}

fn local_sift_down(heap: &mut [LocalItem], mut pos: usize, dirs: &[KeyDir], cols: &[BoundCol<'_>]) {
    let len = heap.len();
    loop {
        let left = (pos << 1) + 1;
        if left >= len {
            break;
        }
        let right = left + 1;
        let largest = if right < len && compare_local_items(heap[right], heap[left], dirs, cols) == Ordering::Greater {
            right
        } else {
            left
        };
        if compare_local_items(heap[largest], heap[pos], dirs, cols) == Ordering::Greater {
            heap.swap(pos, largest);
            pos = largest;
        } else {
            break;
        }
    }
}

#[derive(Clone, Copy)]
struct HeapItem {
    batch: u32,
    row: u32,
    seq: u64,
    primary_valid: bool,
    primary_key: u64,
}

pub(super) struct TopKHeap {
    limit: usize,
    dirs: Vec<KeyDir>,
    key_columns: Vec<usize>,
    sources: Vec<Option<Source>>,
    free_slots: Vec<u32>,
    source_rows: usize,
    live_sources: usize,
    retained_bytes: usize,
    heap: Vec<HeapItem>,
    next_seq: u64,
    reservation: Arc<MemoryReservation>,
}

impl TopKHeap {
    /// Returns `Ok(Some(heap))` when every sort key's declared type qualifies for
    /// fast primitive Top-K execution, or `Ok(None)` to use the general block sort.
    pub(super) fn try_new(
        limit: usize,
        key_types: &[LogicalType],
        plan: &SortPlan,
        key_columns: &[usize],
    ) -> Result<Option<Self>> {
        if limit == 0 || limit >= u32::MAX as usize || key_types.is_empty() || key_types.len() != plan.order.len() || key_types.len() != key_columns.len() {
            return Ok(None);
        }
        let heap_bytes = limit
            .checked_mul(size_of::<HeapItem>())
            .and_then(|b| b.checked_add(plan.order.len().checked_mul(
                size_of::<KeyDir>() + size_of::<usize>() + size_of::<BoundCol<'_>>(),
            )?))
            .and_then(|b| b.checked_add(512))
            .ok_or_else(sort_size_error)?;
        let Some(reservation) = plan.work.memory().try_reserve(heap_bytes) else {
            return Ok(None);
        };
        let mut dirs = Vec::with_capacity(plan.order.len());
        for (ty, expr) in key_types.iter().zip(&plan.order) {
            let Some(spec) = TopKKeySpec::from_logical(ty) else {
                return Ok(None);
            };
            dirs.push(KeyDir { spec, descending: expr.descending, nulls_first: expr.nulls_first });
        }
        Ok(Some(Self {
            limit,
            dirs,
            key_columns: key_columns.to_vec(),
            sources: Vec::new(),
            free_slots: Vec::new(),
            source_rows: 0,
            live_sources: 0,
            retained_bytes: 0,
            heap: Vec::with_capacity(limit.min(1024)),
            next_seq: 0,
            reservation,
        }))
    }

    pub(super) fn len(&self) -> usize {
        self.heap.len()
    }

    /// Processes an incoming `batch`. Returns `Ok(None)` if handled by the Top-K
    /// heap, or `Ok(Some(batch))` if `batch` has an incompatible layout and the
    /// caller should fall back to `Block`.
    pub(super) fn push_batch(
        &mut self,
        batch: ColumnBatch,
        plan: &SortPlan,
        config: MorselConfig,
    ) -> Result<Option<ColumnBatch>> {
        if batch.len == 0 {
            return Ok(None);
        }
        let context = plan.work.as_ref();
        if batch.len > u32::MAX as usize {
            return Ok(Some(batch));
        }
        let mut incoming_cols = Vec::with_capacity(self.dirs.len());
        for (&col_idx, &dir) in self.key_columns.iter().zip(&self.dirs) {
            let Some(bound) = batch
                .columns
                .get(col_idx)
                .and_then(|c| BoundCol::bind(c, batch.len, dir.spec))
            else {
                return Ok(Some(batch));
            };
            incoming_cols.push(bound);
        }

        let primary_col = incoming_cols[0];
        let primary_dir = self.dirs[0];
        let single_exact = self.dirs.len() == 1 && primary_dir.spec.is_exact_inline();
        let primary_exact = primary_dir.spec.is_exact_inline();

        // Choose a slot before any eviction. Slots released during this pass may
        // be reused by the next batch, never by comparisons against this one.
        let incoming = self.free_slots.pop().unwrap_or(self.sources.len() as u32);
        let mut source_idx: Option<u32> = None;
        let mut accepted_from_batch = 0usize;

        let workers = config.effective_threads(batch.len);
        let use_parallel = workers > 1
            && self.limit <= 65_536
            && self.limit.saturating_mul(workers) <= batch.len;

        let mut handled_parallel = false;
        if use_parallel {
            let base_seq = self.next_seq;
            let limit = self.limit;
            let dirs = &self.dirs;
            let existing_cutoff = (self.heap.len() == limit).then(|| {
                let w = self.heap[0];
                (w.primary_valid, w.primary_key)
            });
            let ranges = config.balanced_morsel_ranges(batch.len, 2, 1);
            let memory = context.memory();
            let local_bytes = limit.saturating_mul(size_of::<LocalItem>()).saturating_add(64);

            struct LocalWorkerHeap {
                items: Vec<LocalItem>,
                _res: Arc<MemoryReservation>,
            }

            let outcome = run_morsel_workers(
                config,
                &ranges,
                || context.check_cancelled(),
                |_| -> Result<MorselOutcome<LocalWorkerHeap>> {
                    let Some(res) = memory.try_reserve(local_bytes) else {
                        return Ok(MorselOutcome::Fallback);
                    };
                    Ok(MorselOutcome::Done(LocalWorkerHeap {
                        items: Vec::with_capacity(limit.min(1024)),
                        _res: res,
                    }))
                },
                |state, _, range, aborted| -> Result<MorselOutcome<()>> {
                    let work = ScopedMorselWork::new(context, aborted);
                    for row in range.start..range.end {
                        work.check_cancelled_at(row)?;
                        let seq = base_seq + row as u64;
                        let (p_valid, p_key) = primary_col.inline_key(row);

                        if let Some((cut_valid, cut_key)) = existing_cutoff {
                            let c_ord = compare_null_and_u64(
                                p_valid,
                                p_key,
                                cut_valid,
                                cut_key,
                                primary_dir.descending,
                                primary_dir.nulls_first,
                            );
                            if c_ord == Ordering::Greater || (c_ord == Ordering::Equal && single_exact) {
                                continue;
                            }
                        }

                        if state.items.len() < limit {
                            if state.items.len() == state.items.capacity() {
                                let target = limit.min(state.items.len().saturating_mul(2).max(16));
                                state.items.reserve_exact(target - state.items.len());
                            }
                            state.items.push(LocalItem {
                                row: row as u32,
                                seq,
                                primary_valid: p_valid,
                                primary_key: p_key,
                            });
                            let pos = state.items.len() - 1;
                            local_sift_up(&mut state.items, pos, dirs, &incoming_cols);
                            continue;
                        }

                        let worst = state.items[0];
                        let p_ord = compare_null_and_u64(
                            p_valid,
                            p_key,
                            worst.primary_valid,
                            worst.primary_key,
                            primary_dir.descending,
                            primary_dir.nulls_first,
                        );
                        let strictly_better = if p_ord != Ordering::Equal {
                            p_ord == Ordering::Less
                        } else if single_exact {
                            // Local worker claims morsels in strictly increasing row order -> seq > worst.seq.
                            false
                        } else {
                            let cand = LocalItem {
                                row: row as u32,
                                seq,
                                primary_valid: p_valid,
                                primary_key: p_key,
                            };
                            compare_local_items(cand, worst, dirs, &incoming_cols) == Ordering::Less
                        };

                        if !strictly_better {
                            continue;
                        }
                        state.items[0] = LocalItem {
                            row: row as u32,
                            seq,
                            primary_valid: p_valid,
                            primary_key: p_key,
                        };
                        local_sift_down(&mut state.items, 0, dirs, &incoming_cols);
                    }
                    Ok(MorselOutcome::Done(()))
                },
            )?;

            if let MorselOutcome::Done(worker_heaps) = outcome {
                handled_parallel = true;
                self.next_seq += batch.len as u64;
                let total_survivors: usize = worker_heaps.iter().map(|h| h.items.len()).sum();
                let mut survivors = Vec::with_capacity(total_survivors);
                for h in worker_heaps {
                    survivors.extend(h.items);
                }
                // Sort survivors by exact global arrival `seq` so Phase 2 merge
                // preserves 100% identical tie-breaking to single-threaded execution.
                survivors.sort_unstable_by_key(|it| it.seq);

                for cand in survivors {
                    let row = cand.row as usize;
                    let seq = cand.seq;
                    let (p_valid, p_key) = (cand.primary_valid, cand.primary_key);

                    if self.heap.len() < self.limit {
                        let b_idx = *source_idx.get_or_insert(incoming);
                        accepted_from_batch += 1;
                        let item = HeapItem {
                            batch: b_idx,
                            row: cand.row,
                            seq,
                            primary_valid: p_valid,
                            primary_key: p_key,
                        };
                        if self.heap.len() == self.heap.capacity() {
                            let target = self.limit.min(self.heap.len().saturating_mul(2).max(16));
                            self.heap.reserve_exact(target - self.heap.len());
                        }
                        self.heap.push(item);
                        let pos = self.heap.len() - 1;
                        self.sift_up_with_incoming(pos, b_idx, &incoming_cols);
                        continue;
                    }

                    let worst = self.heap[0];
                    let p_ord = compare_null_and_u64(
                        p_valid,
                        p_key,
                        worst.primary_valid,
                        worst.primary_key,
                        primary_dir.descending,
                        primary_dir.nulls_first,
                    );
                    let strictly_better = if p_ord != Ordering::Equal {
                        p_ord == Ordering::Less
                    } else if single_exact {
                        false
                    } else {
                        let start_key = usize::from(primary_exact);
                        self.compare_incoming_to_item(row, seq, &incoming_cols, worst, start_key, source_idx)
                            == Ordering::Less
                    };
                    if !strictly_better {
                        continue;
                    }

                    let b_idx = *source_idx.get_or_insert(incoming);
                    accepted_from_batch += 1;
                    let evicted = self.heap[0];
                    if evicted.batch == b_idx {
                        accepted_from_batch -= 1;
                    } else {
                        self.decrement_source(evicted.batch as usize, plan)?;
                    }
                    self.heap[0] = HeapItem {
                        batch: b_idx,
                        row: cand.row,
                        seq,
                        primary_valid: p_valid,
                        primary_key: p_key,
                    };
                    self.sift_down_with_incoming(0, b_idx, &incoming_cols);
                }
            }
        }

        if !handled_parallel {
            for row in 0..batch.len {
                context.check_cancelled_at(row)?;
                let seq = self.next_seq;
                self.next_seq += 1;
                let (p_valid, p_key) = primary_col.inline_key(row);

                if self.heap.len() < self.limit {
                    let b_idx = *source_idx.get_or_insert(incoming);
                    accepted_from_batch += 1;
                    let item = HeapItem {
                        batch: b_idx,
                        row: row as u32,
                        seq,
                        primary_valid: p_valid,
                        primary_key: p_key,
                    };
                    if self.heap.len() == self.heap.capacity() {
                        let target = self.limit.min(self.heap.len().saturating_mul(2));
                        self.heap.reserve_exact(target - self.heap.len());
                    }
                    self.heap.push(item);
                    let pos = self.heap.len() - 1;
                    self.sift_up_with_incoming(pos, b_idx, &incoming_cols);
                    continue;
                }

                // Fast O(1) rejection test against heap[0] (the worst row in the current Top-K).
                let worst = self.heap[0];
                let p_ord = compare_null_and_u64(
                    p_valid,
                    p_key,
                    worst.primary_valid,
                    worst.primary_key,
                    primary_dir.descending,
                    primary_dir.nulls_first,
                );
                let strictly_better = if p_ord != Ordering::Equal {
                    p_ord == Ordering::Less
                } else if single_exact {
                    // Exact primary key tie: incoming `seq > worst.seq`, so incoming loses stably.
                    false
                } else {
                    // Prefix/primary tie with byte primary or multi-key sort: resolve full comparison.
                    let start_key = usize::from(primary_exact);
                    self.compare_incoming_to_item(row, seq, &incoming_cols, worst, start_key, source_idx)
                        == Ordering::Less
                };

                if !strictly_better {
                    continue;
                }

                // Incoming row beats heap[0]: evict heap[0] and sift down.
                let b_idx = *source_idx.get_or_insert(incoming);
                accepted_from_batch += 1;
                let evicted = self.heap[0];
                if evicted.batch == b_idx {
                    accepted_from_batch -= 1;
                } else {
                    self.decrement_source(evicted.batch as usize, plan)?;
                }
                self.heap[0] = HeapItem {
                    batch: b_idx,
                    row: row as u32,
                    seq,
                    primary_valid: p_valid,
                    primary_key: p_key,
                };
                self.sift_down_with_incoming(0, b_idx, &incoming_cols);
            }
        }

        // Only retain `batch` if at least one of its rows survived in the heap!
        if accepted_from_batch > 0 {
            let batch_bytes = batch.working_set_bytes(context.memory())?;
            let batch_rows = batch.len;
            let source = Some(Source { batch, remaining: accepted_from_batch });
            if incoming as usize == self.sources.len() {
                self.reserve_source_slot()?;
                self.sources.push(source);
            } else {
                self.sources[incoming as usize] = source;
            }
            self.live_sources += 1;
            self.source_rows += batch_rows;
            self.retained_bytes = self.retained_bytes.saturating_add(batch_bytes);
            // Compact if retained batches hold far more rows/bytes than `limit`.
            let mem_limit = context.options().memory_bytes;
            if self.retained_bytes > mem_limit / 2
                || (self.live_sources > 4 && self.source_rows > self.limit.saturating_mul(4))
            {
                self.compact(plan)?;
            }
        } else if (incoming as usize) < self.sources.len() {
            self.free_slots.push(incoming);
        }
        Ok(None)
    }

    fn decrement_source(&mut self, idx: usize, plan: &SortPlan) -> Result<()> {
        if let Some(src) = self.sources[idx].as_mut() {
            src.remaining -= 1;
            if src.remaining == 0 {
                let rows = src.batch.len;
                let bytes = src.batch.working_set_bytes(plan.work.memory())?;
                self.retained_bytes = self.retained_bytes.saturating_sub(bytes);
                self.sources[idx] = None;
                self.free_slots.push(idx as u32);
                self.live_sources = self.live_sources.saturating_sub(1);
                self.source_rows = self.source_rows.saturating_sub(rows);
            }
        }
        Ok(())
    }

    // Reserve room for each source and its eventual vacant slot together.
    fn reserve_source_slot(&mut self) -> Result<()> {
        let capacity = self.sources.capacity();
        if self.sources.len() == capacity {
            let target = capacity.saturating_mul(2).max(4).min(self.limit + 1);
            let growth = (target - capacity)
                .checked_mul(size_of::<Option<Source>>() + size_of::<u32>())
                .ok_or_else(sort_size_error)?;
            let lease = Arc::get_mut(&mut self.reservation).expect("TopKHeap owns its reservation");
            lease.grow_to(lease.bytes().checked_add(growth).ok_or_else(sort_size_error)?)?;
            self.sources.reserve_exact(target - capacity);
            self.free_slots.reserve_exact(target - self.free_slots.len());
        }
        Ok(())
    }

    /// Compacts all `<= limit` surviving rows in the heap into a single compact
    /// `ColumnBatch`, releasing all old bulky source batches.
    fn compact(&mut self, plan: &SortPlan) -> Result<()> {
        if self.heap.is_empty() || self.live_sources <= 1 {
            return Ok(());
        }
        let memory = plan.work.memory();
        let compacted = self.gather_survivors(plan)?;
        let compacted_bytes = compacted.working_set_bytes(memory)?;
        let compacted_len = compacted.len;
        self.sources.clear();
        self.free_slots.clear();
        self.sources.push(Some(Source { batch: compacted, remaining: self.heap.len() }));
        for (new_row, item) in self.heap.iter_mut().enumerate() {
            item.batch = 0;
            item.row = new_row as u32;
        }
        self.live_sources = 1;
        self.source_rows = compacted_len;
        self.retained_bytes = compacted_bytes;
        Ok(())
    }

    #[inline]
    fn compare_incoming_to_item(
        &self,
        incoming_row: usize,
        incoming_seq: u64,
        incoming_cols: &[BoundCol<'_>],
        item: HeapItem,
        start_key: usize,
        incoming_batch_id: Option<u32>,
    ) -> Ordering {
        for key_idx in start_key..self.dirs.len() {
            let dir = self.dirs[key_idx];
            let lcol = incoming_cols[key_idx];
            let rcol = if incoming_batch_id == Some(item.batch) {
                incoming_cols[key_idx]
            } else {
                let rbatch = &self.sources[item.batch as usize].as_ref().expect("live source").batch;
                BoundCol::bind(&rbatch.columns[self.key_columns[key_idx]], rbatch.len, dir.spec)
                    .expect("admitted TopK source batch")
            };
            let ord = compare_col_cells(lcol, incoming_row, rcol, item.row as usize, dir);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        incoming_seq.cmp(&item.seq)
    }

    #[inline]
    fn compare_items_with_incoming(
        &self,
        a: HeapItem,
        b: HeapItem,
        incoming_batch_id: u32,
        incoming_cols: &[BoundCol<'_>],
    ) -> Ordering {
        let primary_dir = self.dirs[0];
        let p_ord = compare_null_and_u64(
            a.primary_valid,
            a.primary_key,
            b.primary_valid,
            b.primary_key,
            primary_dir.descending,
            primary_dir.nulls_first,
        );
        if p_ord != Ordering::Equal {
            return p_ord;
        }
        let start_key = usize::from(primary_dir.spec.is_exact_inline());
        for key_idx in start_key..self.dirs.len() {
            let dir = self.dirs[key_idx];
            let col_idx = self.key_columns[key_idx];
            let lcol = if a.batch == incoming_batch_id {
                incoming_cols[key_idx]
            } else {
                let batch = &self.sources[a.batch as usize].as_ref().expect("live source").batch;
                BoundCol::bind(&batch.columns[col_idx], batch.len, dir.spec)
                    .expect("admitted TopK source batch")
            };
            let rcol = if b.batch == incoming_batch_id {
                incoming_cols[key_idx]
            } else {
                let batch = &self.sources[b.batch as usize].as_ref().expect("live source").batch;
                BoundCol::bind(&batch.columns[col_idx], batch.len, dir.spec)
                    .expect("admitted TopK source batch")
            };
            let ord = compare_col_cells(lcol, a.row as usize, rcol, b.row as usize, dir);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        a.seq.cmp(&b.seq)
    }

    #[inline]
    fn compare_stored_items(&self, a: HeapItem, b: HeapItem) -> Ordering {
        let primary_dir = self.dirs[0];
        let p_ord = compare_null_and_u64(
            a.primary_valid,
            a.primary_key,
            b.primary_valid,
            b.primary_key,
            primary_dir.descending,
            primary_dir.nulls_first,
        );
        if p_ord != Ordering::Equal {
            return p_ord;
        }
        let start_key = usize::from(primary_dir.spec.is_exact_inline());
        for key_idx in start_key..self.dirs.len() {
            let dir = self.dirs[key_idx];
            let col_idx = self.key_columns[key_idx];
            let lbatch = &self.sources[a.batch as usize].as_ref().expect("live source").batch;
            let rbatch = &self.sources[b.batch as usize].as_ref().expect("live source").batch;
            let lcol = BoundCol::bind(&lbatch.columns[col_idx], lbatch.len, dir.spec)
                .expect("admitted TopK source batch");
            let rcol = BoundCol::bind(&rbatch.columns[col_idx], rbatch.len, dir.spec)
                .expect("admitted TopK source batch");
            let ord = compare_col_cells(lcol, a.row as usize, rcol, b.row as usize, dir);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        a.seq.cmp(&b.seq)
    }

    fn sift_up_with_incoming(&mut self, mut pos: usize, incoming_batch_id: u32, incoming_cols: &[BoundCol<'_>]) {
        while pos > 0 {
            let parent = (pos - 1) >> 1;
            if self.compare_items_with_incoming(
                self.heap[pos],
                self.heap[parent],
                incoming_batch_id,
                incoming_cols,
            ) == Ordering::Greater
            {
                self.heap.swap(pos, parent);
                pos = parent;
            } else {
                break;
            }
        }
    }

    fn sift_down_with_incoming(&mut self, mut pos: usize, incoming_batch_id: u32, incoming_cols: &[BoundCol<'_>]) {
        let len = self.heap.len();
        loop {
            let left = (pos << 1) + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let largest_child = if right < len
                && self.compare_items_with_incoming(
                    self.heap[right],
                    self.heap[left],
                    incoming_batch_id,
                    incoming_cols,
                ) == Ordering::Greater
            {
                right
            } else {
                left
            };
            if self.compare_items_with_incoming(
                self.heap[largest_child],
                self.heap[pos],
                incoming_batch_id,
                incoming_cols,
            ) == Ordering::Greater
            {
                self.heap.swap(pos, largest_child);
                pos = largest_child;
            } else {
                break;
            }
        }
    }

    /// Tests whether the `limit`-th (worst) row currently in the heap strictly
    /// precedes `bound`, allowing the sort to stop consuming `input` early.
    pub(super) fn cutoff_precedes(
        &self,
        plan: &SortPlan,
        shape: BatchShape,
        bound: &OrderBound,
    ) -> Result<bool> {
        let [key, tail @ ..] = plan.order.as_slice() else {
            return Ok(false);
        };
        let direction = Direction::new(key.descending, key.nulls_first);
        let key_type = &plan.schema.fields()[self.key_columns[0]].data_type;
        if !bound_cutoff::consults(
            direction == bound.direction(),
            is_bound_comparable_type(key_type),
            self.limit,
            self.heap.len(),
        ) {
            return Ok(false);
        }
        // `heap[0]` is the maximum (worst) of the top `limit` rows = the `limit`-th ordered row.
        let cutoff = self.heap[0];
        let batch = &self.sources[cutoff.batch as usize].as_ref().expect("live source").batch;
        let row = cutoff.row as usize;
        let _scratch = plan
            .work
            .memory()
            .reserve(key_bound(batch, &self.key_columns, row, size_of::<Value>())?)?;
        let value = batch.columns[self.key_columns[0]].execution_value(row, shape.admits_dates())?;
        let key = OrderKey::from_value(&value, ZoneId::parse(plan.work.timezone())?)?;
        let order = bound_cutoff::Comparison::from(direction.compare_key(&key, bound.key()));
        let row_iid = match tail {
            [] => None,
            [tie] => {
                let iid_column = self.key_columns[1];
                let field = &plan.schema.fields()[iid_column];
                let is_iid = field.name == rtdb_format::system_column::SystemColumn::Iid.name()
                    && field.data_type == LogicalType::Scalar(ScalarType::FixedSizeBinary(16));
                if !bound_cutoff::iid_tie(direction.descending, tie.descending, is_iid) {
                    return Ok(false);
                }
                let Value::FixedSizeBinary(iid) =
                    batch.columns[iid_column].execution_value(row, shape.admits_dates())?
                else {
                    return Ok(false);
                };
                Some(u128::from_be_bytes(*Iid::from_slice(&iid)?.as_bytes()))
            }
            _ => return Ok(false),
        };
        let bound_iid = bound.iid().map(|iid| u128::from_be_bytes(*iid.as_bytes()));
        Ok(bound_cutoff::precedes(direction.descending, order, row_iid, bound_iid))
    }

    /// Flushes all surviving rows into a single compact `ColumnBatch` (in arrival
    /// order) for seamless fallback to the general `Block` path if a heterogeneous
    /// batch arrives mid-stream.
    pub(super) fn into_fallback_batch(mut self, plan: &SortPlan) -> Result<Option<ColumnBatch>> {
        if self.heap.is_empty() {
            return Ok(None);
        }
        // Preserve original arrival order so fallback stable sort keeps exact tie-breaking!
        self.heap.sort_unstable_by_key(|item| item.seq);
        self.gather_survivors(plan).map(Some)
    }

    fn gather_survivors(&self, plan: &SortPlan) -> Result<ColumnBatch> {
        let memory = plan.work.memory();
        let width = plan.schema.len();
        let scratch = width.saturating_mul(size_of::<usize>())
            .saturating_add(self.sources.len().saturating_mul(size_of::<usize>()))
            .saturating_add(self.live_sources.saturating_mul(size_of::<&ColumnBatch>()))
            .saturating_add(self.heap.len().saturating_mul(size_of::<(usize, usize)>()));
        let _charge = memory.reserve(scratch)?;
        let all_cols: Vec<usize> = (0..width).collect();
        let mut slot_map = vec![usize::MAX; self.sources.len()];
        let mut live_batches = Vec::with_capacity(self.live_sources);
        let mut rows = Vec::with_capacity(self.heap.len());
        for item in &self.heap {
            let src_idx = item.batch as usize;
            let mapped = if slot_map[src_idx] != usize::MAX {
                slot_map[src_idx]
            } else {
                let id = live_batches.len();
                slot_map[src_idx] = id;
                live_batches.push(&self.sources[src_idx].as_ref().expect("live source").batch);
                id
            };
            rows.push((mapped, item.row as usize));
        }
        gather_rows(&live_batches, &rows, &all_cols, GatherCustody::Compact, memory)
    }

    /// Sorts the surviving `<= limit` rows, skips `offset` rows immediately without
    /// materializing them, and returns a [`MemoryRun`] ready to emit only the
    /// final surviving rows via `gather`.
    pub(super) fn finish(mut self, offset: usize, plan: &SortPlan) -> Result<MemoryRun> {
        let context = plan.work.as_ref();
        context.check_cancelled()?;
        // Sort surviving <= K items into final ascending order (`O(K log K)`).
        let mut items = std::mem::take(&mut self.heap);
        items.sort_unstable_by(|&a, &b| self.compare_stored_items(a, b));

        let skip = offset.min(items.len());
        for evicted in &items[..skip] {
            self.decrement_source(evicted.batch as usize, plan)?;
        }
        let kept = &items[skip..];
        let mut output = context.memory().reserve(kept.len().saturating_mul(
            size_of::<(usize, usize)>() + size_of::<usize>(),
        ))?;
        let positions: Vec<(usize, usize)> = kept
            .iter()
            .map(|item| (item.batch as usize, item.row as usize))
            .collect();
        let order: Vec<usize> = (0..positions.len()).collect();

        drop(items);
        drop(self.free_slots);
        drop(self.dirs);
        drop(self.key_columns);
        let source_bytes = self.sources.capacity().saturating_mul(size_of::<Option<Source>>());
        let lease = Arc::get_mut(&mut self.reservation).expect("TopKHeap owns its reservation");
        lease.shrink_to(source_bytes.saturating_add(256))?;
        lease.absorb(Arc::get_mut(&mut output).expect("exclusive output charge"))?;
        Ok(MemoryRun {
            batches: self.sources,
            positions,
            order: order.into_iter(),
            _scratch: self.reservation,
        })
    }
}
