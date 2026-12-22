//! Vectorized columnar aggregations and primitive `GROUP BY` key mapping.
//!
//! Provides:
//! - Direct O(1) / primitive-slice accumulation for `COUNT(*)`, `COUNT(col)`,
//!   `SUM(i64/f64)`, `AVG(i64/f64)`, `MIN(i64/f64/utf8)`, and `MAX(i64/f64/utf8)`.
//!   Integer sums and averages keep an exact 128-bit sum and a contributor
//!   count per group and narrow once at the end. Floating sums and averages
//!   use `LinearSum`'s exact order-independent superaccumulator so single-thread
//!   and parallel morsel merges are 100% bit-exact identical.
//! - Compact `MemoryBudget`-accounted flat columnar accumulators that emit Arrow
//!   arrays directly without per-row `Value` boxing, with lossless demotion to
//!   [`ScalarGroups`] if a later batch has an incompatible layout.
//! - Direct primitive `GROUP BY` key tables (`Int64`, `Utf8`, `Boolean`, zoned
//!   `Timestamp`, single-column and multi-column) mapping rows directly to
//!   compact `group_id: u32` slots in exact first-seen order.
//! - Two-phase morsel-driven parallel global and grouped aggregation with
//!   deterministic P-way merge preserving exact first-seen group order.

use std::mem::size_of;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, NullArray, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{BatchWork, Column, ColumnBatch, PredicateSelection};
use rtdb_plan::{AggregateExpr, AggregateFunction, Field as PlanField};
use rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    exact_sum::{LinearSum, Total},
    float_order::f64_key,
    logical::{LogicalType, ScalarType, TimeUnit},
    value::Value,
};

use crate::aggregate::AggregateWork;
use crate::grouped::{GroupMapping, GroupStates, ScalarGroups};
use crate::invalid;
use crate::morsel::{
    MorselConfig, MorselOutcome, ScopedMorselWork, run_morsel_workers, slice_arrow_batch_readonly,
};
use crate::reduction::{AggregateTypes, ScalarState, without_nullability};

fn agg_size_error() -> rtdb_value::error::Anomaly {
    invalid(crate::errors::AGGREGATE_SIZE, "Vectorized aggregate state exceeds addressable memory")
}

/// Plain non-nested, non-union, non-REE Arrow types whose top-level `array.nulls()`
/// bitmap is exact for SQL nullness and whose cells cannot fail to read.
fn is_flat_null_exact_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::Binary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(..)
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Duration(_)
    )
}

// ============================================================================
// Part 1: Vectorized COUNT(*) / COUNT(col) fast path
// ============================================================================

/// Fast O(1) check whether `COUNT(*)` or `COUNT(col)` can run on the vectorized path.
pub(crate) fn can_accumulate_counts(
    batch: &ColumnBatch,
    all: bool,
    argument: Option<usize>,
) -> bool {
    if all {
        return true;
    }
    let Some(pos) = argument else {
        return false;
    };
    let Some(Column::Arrow { array, field, logical }) = batch.columns.get(pos) else {
        return false;
    };
    array.len() == batch.len
        && array.data_type() == field.data_type()
        && field.metadata().is_empty()
        && is_flat_null_exact_type(array.data_type())
        && !logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing))
}

/// Attempts to accumulate `COUNT(*)` or `COUNT(col)` directly over Arrow arrays
/// and bitmaps. Returns `Ok(true)` if handled, or `Ok(false)` to fall back.
pub(crate) fn try_accumulate_counts(
    counts: &mut [i64],
    batch: &ColumnBatch,
    mapping: GroupMapping<'_>,
    all: bool,
    argument: Option<usize>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
) -> Result<bool> {
    let len = batch.len;
    if len == 0 {
        return Ok(true);
    }

    // Extract optional flat Arrow null buffer for COUNT(col).
    let (all_null, col_nulls): (bool, Option<&NullBuffer>) = if all {
        (false, None)
    } else {
        let Some(pos) = argument else {
            return Ok(false);
        };
        let Some(Column::Arrow { array, field, logical }) = batch.columns.get(pos) else {
            return Ok(false);
        };
        if array.len() != len
            || array.data_type() != field.data_type()
            || !field.metadata().is_empty()
            || !is_flat_null_exact_type(array.data_type())
            || logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing))
        {
            return Ok(false);
        }
        if array.data_type() == &DataType::Null {
            (true, None)
        } else if array.null_count() == 0 {
            (false, None)
        } else {
            (false, array.nulls())
        }
    };

    if all_null {
        return Ok(true);
    }

    match mapping {
        GroupMapping::Global(_) => {
            let delta: usize = match (filter, col_nulls) {
                (None, None) => len,
                (Some(sel), None) => sel.count(),
                (None, Some(nulls)) => len - nulls.null_count(),
                (Some(sel), Some(nulls)) => {
                    let mut total = 0usize;
                    let sel_chunks = sel.mask().values().bit_chunks();
                    let null_chunks = nulls.inner().bit_chunks();
                    for (idx, (a, b)) in sel_chunks.iter().zip(null_chunks.iter()).enumerate() {
                        if idx & 15 == 0 {
                            work.check_cancelled()?;
                        }
                        total += (a & b).count_ones() as usize;
                    }
                    if sel_chunks.remainder_len() > 0 {
                        total += (sel_chunks.remainder_bits() & null_chunks.remainder_bits()).count_ones() as usize;
                    }
                    total
                }
            };
            counts[0] = counts[0].wrapping_add(delta as i64);
            Ok(true)
        }
        GroupMapping::Grouped(groups) => {
            match (filter, col_nulls) {
                (None, None) => {
                    for (row, &g) in groups.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        counts[g as usize] = counts[g as usize].wrapping_add(1);
                    }
                }
                (Some(sel), None) => {
                    for (row, &g) in groups.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        if sel.contains(row) {
                            counts[g as usize] = counts[g as usize].wrapping_add(1);
                        }
                    }
                }
                (None, Some(nulls)) => {
                    for (row, &g) in groups.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        if nulls.is_valid(row) {
                            counts[g as usize] = counts[g as usize].wrapping_add(1);
                        }
                    }
                }
                (Some(sel), Some(nulls)) => {
                    for (row, &g) in groups.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        if sel.contains(row) && nulls.is_valid(row) {
                            counts[g as usize] = counts[g as usize].wrapping_add(1);
                        }
                    }
                }
            }
            Ok(true)
        }
    }
}

// ============================================================================
// Part 2: Flat MemoryBudget-accounted Vectorized Accumulators
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VectorizedKind {
    SumI64,
    AvgI64,
    SumF64,
    AvgF64,
    MinI64,
    MaxI64,
    MinF64,
    MaxF64,
    MinUtf8,
    MaxUtf8,
}

enum AccStorage {
    /// Exact integer sums and their non-null contributor counts. Wrapping
    /// 128-bit addition is exact while the true sum fits, which fewer than
    /// 2^64 contributors of at most 2^63 each guarantee.
    Linear { sums: Vec<i128>, counts: Vec<i64> },
    /// Exact order-independent floating-point superaccumulator (`LinearSum`)
    /// so single-thread and parallel morsel merges agree bit-for-bit.
    ExactFloat { sums: Vec<LinearSum>, fraction_bytes: usize },
    I64 { values: Vec<i64>, valid: Vec<u8> },
    F64 { values: Vec<f64>, valid: Vec<u8> },
    Utf8 { values: Vec<Option<String>>, string_bytes: usize },
}

pub(crate) struct VectorizedAccumulator {
    kind: VectorizedKind,
    storage: AccStorage,
    memory: Arc<MemoryBudget>,
    reservation: Arc<MemoryReservation>,
}

impl VectorizedAccumulator {
    /// Returns `Some(Ok(acc))` when the aggregate expression and declared types
    /// qualify for flat columnar vectorized accumulation.
    pub(crate) fn try_new(
        aggregate: &AggregateExpr,
        types: &AggregateTypes,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let input = without_nullability(types.input());
        let output = without_nullability(types.output_type());
        let kind = match (&aggregate.function, input, output) {
            (AggregateFunction::Sum, LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::I64)) => {
                VectorizedKind::SumI64
            }
            (AggregateFunction::Average, LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::F64)) => {
                VectorizedKind::AvgI64
            }
            (AggregateFunction::Sum, LogicalType::Scalar(ScalarType::F64), LogicalType::Scalar(ScalarType::F64)) => {
                VectorizedKind::SumF64
            }
            (AggregateFunction::Average, LogicalType::Scalar(ScalarType::F64), LogicalType::Scalar(ScalarType::F64)) => {
                VectorizedKind::AvgF64
            }
            (AggregateFunction::Min, LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::I64)) => {
                VectorizedKind::MinI64
            }
            (AggregateFunction::Max, LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::I64)) => {
                VectorizedKind::MaxI64
            }
            (AggregateFunction::Min, LogicalType::Scalar(ScalarType::F64), LogicalType::Scalar(ScalarType::F64)) => {
                VectorizedKind::MinF64
            }
            (AggregateFunction::Max, LogicalType::Scalar(ScalarType::F64), LogicalType::Scalar(ScalarType::F64)) => {
                VectorizedKind::MaxF64
            }
            (AggregateFunction::Min, LogicalType::Scalar(ScalarType::Utf8), LogicalType::Scalar(ScalarType::Utf8)) => {
                VectorizedKind::MinUtf8
            }
            (AggregateFunction::Max, LogicalType::Scalar(ScalarType::Utf8), LogicalType::Scalar(ScalarType::Utf8)) => {
                VectorizedKind::MaxUtf8
            }
            _ => return Ok(None),
        };

        let storage = match kind {
            VectorizedKind::SumI64 | VectorizedKind::AvgI64 => AccStorage::Linear { sums: Vec::new(), counts: Vec::new() },
            VectorizedKind::SumF64 | VectorizedKind::AvgF64 => AccStorage::ExactFloat { sums: Vec::new(), fraction_bytes: 0 },
            VectorizedKind::MinI64 | VectorizedKind::MaxI64 => AccStorage::I64 { values: Vec::new(), valid: Vec::new() },
            VectorizedKind::MinF64 | VectorizedKind::MaxF64 => AccStorage::F64 { values: Vec::new(), valid: Vec::new() },
            VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8 => {
                AccStorage::Utf8 { values: Vec::new(), string_bytes: 0 }
            }
        };

        let reservation = memory.reserve(0)?;
        Ok(Some(Self { kind, storage, memory: Arc::clone(memory), reservation }))
    }

    pub(crate) fn new_empty_like(&self) -> Result<Self> {
        let storage = match self.kind {
            VectorizedKind::SumI64 | VectorizedKind::AvgI64 => AccStorage::Linear { sums: Vec::new(), counts: Vec::new() },
            VectorizedKind::SumF64 | VectorizedKind::AvgF64 => AccStorage::ExactFloat { sums: Vec::new(), fraction_bytes: 0 },
            VectorizedKind::MinI64 | VectorizedKind::MaxI64 => AccStorage::I64 { values: Vec::new(), valid: Vec::new() },
            VectorizedKind::MinF64 | VectorizedKind::MaxF64 => AccStorage::F64 { values: Vec::new(), valid: Vec::new() },
            VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8 => {
                AccStorage::Utf8 { values: Vec::new(), string_bytes: 0 }
            }
        };
        let reservation = self.memory.reserve(0)?;
        Ok(Self { kind: self.kind, storage, memory: Arc::clone(&self.memory), reservation })
    }

    pub(crate) fn is_f64_extremum(&self) -> bool {
        matches!(self.kind, VectorizedKind::MinF64 | VectorizedKind::MaxF64)
    }

    pub(crate) fn can_accumulate(&self, batch: &ColumnBatch, argument: Option<usize>) -> bool {
        let Some(pos) = argument else {
            return false;
        };
        let Some(Column::Arrow { array, field, logical }) = batch.columns.get(pos) else {
            return false;
        };
        if array.len() != batch.len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
            return false;
        }
        if logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing)) {
            return false;
        }
        if array.data_type() == &DataType::Null {
            return true;
        }
        let expected_scalar = match self.kind {
            VectorizedKind::SumI64 | VectorizedKind::AvgI64 | VectorizedKind::MinI64 | VectorizedKind::MaxI64 => ScalarType::I64,
            VectorizedKind::SumF64 | VectorizedKind::AvgF64 | VectorizedKind::MinF64 | VectorizedKind::MaxF64 => ScalarType::F64,
            VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8 => ScalarType::Utf8,
        };
        if let Some(l) = logical
            && without_nullability(l) != &LogicalType::Scalar(expected_scalar.clone())
        {
            return false;
        }
        match expected_scalar {
            ScalarType::I64 => array.data_type() == &DataType::Int64,
            ScalarType::F64 => array.data_type() == &DataType::Float64,
            ScalarType::Utf8 => array.data_type() == &DataType::Utf8,
            _ => false,
        }
    }

    pub(crate) fn ensure(&mut self, count: usize) -> Result<()> {
        let current = self.len();
        if current >= count {
            return Ok(());
        }
        let bytes = self.storage_bytes_for(count)?;
        let reservation = self.memory.reserve(bytes)?;
        match &mut self.storage {
            AccStorage::Linear { sums, counts } => {
                sums.reserve_exact(count - current);
                counts.reserve_exact(count - current);
                sums.resize(count, 0);
                counts.resize(count, 0);
            }
            AccStorage::ExactFloat { sums, .. } => {
                sums.reserve_exact(count - current);
                sums.resize_with(count, LinearSum::default);
            }
            AccStorage::I64 { values, valid } => {
                values.reserve_exact(count - current);
                valid.reserve_exact(count - current);
                values.resize(count, 0);
                valid.resize(count, 0);
            }
            AccStorage::F64 { values, valid } => {
                values.reserve_exact(count - current);
                valid.reserve_exact(count - current);
                values.resize(count, 0.0);
                valid.resize(count, 0);
            }
            AccStorage::Utf8 { values, .. } => {
                values.reserve_exact(count - current);
                values.resize(count, None);
            }
        }
        self.reservation = reservation;
        Ok(())
    }

    fn len(&self) -> usize {
        match &self.storage {
            AccStorage::Linear { counts, .. } => counts.len(),
            AccStorage::ExactFloat { sums, .. } => sums.len(),
            AccStorage::I64 { values, .. } => values.len(),
            AccStorage::F64 { values, .. } => values.len(),
            AccStorage::Utf8 { values, .. } => values.len(),
        }
    }

    fn storage_bytes_for(&self, count: usize) -> Result<usize> {
        match &self.storage {
            AccStorage::Linear { .. } => count
                .checked_mul(size_of::<i128>() + size_of::<i64>())
                .ok_or_else(agg_size_error),
            AccStorage::ExactFloat { fraction_bytes, .. } => count
                .checked_mul(size_of::<LinearSum>())
                .and_then(|b| b.checked_add(*fraction_bytes))
                .ok_or_else(agg_size_error),
            AccStorage::I64 { .. } => count
                .checked_mul(size_of::<i64>() + size_of::<u8>())
                .ok_or_else(agg_size_error),
            AccStorage::F64 { .. } => count
                .checked_mul(size_of::<f64>() + size_of::<u8>())
                .ok_or_else(agg_size_error),
            AccStorage::Utf8 { string_bytes, .. } => count
                .checked_mul(size_of::<Option<String>>())
                .and_then(|b| b.checked_add(*string_bytes))
                .ok_or_else(agg_size_error),
        }
    }

    /// Accumulates `batch` into this vectorized accumulator.
    /// Returns `Ok(true)` if handled on the fast path, or `Ok(false)` if this
    /// batch's column layout requires demotion to `ScalarGroups`.
    pub(crate) fn try_accumulate(
        &mut self,
        batch: &ColumnBatch,
        argument: Option<usize>,
        mapping: GroupMapping<'_>,
        filter: Option<&PredicateSelection>,
        group_count: usize,
        work: &impl BatchWork,
    ) -> Result<bool> {
        let Some(pos) = argument else {
            return Ok(false);
        };
        let Some(Column::Arrow { array, field, logical }) = batch.columns.get(pos) else {
            return Ok(false);
        };
        if array.len() != batch.len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
            return Ok(false);
        }
        if logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing)) {
            return Ok(false);
        }

        // All-NULL column: every row is NULL, which is a no-op for SUM/AVG/MIN/MAX.
        if array.data_type() == &DataType::Null {
            self.ensure(group_count)?;
            return Ok(true);
        }

        // Check expected physical and logical types match this accumulator's kind.
        let expected_scalar = match self.kind {
            VectorizedKind::SumI64 | VectorizedKind::AvgI64 | VectorizedKind::MinI64 | VectorizedKind::MaxI64 => ScalarType::I64,
            VectorizedKind::SumF64 | VectorizedKind::AvgF64 | VectorizedKind::MinF64 | VectorizedKind::MaxF64 => ScalarType::F64,
            VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8 => ScalarType::Utf8,
        };
        if let Some(l) = logical
            && without_nullability(l) != &LogicalType::Scalar(expected_scalar.clone())
        {
            return Ok(false);
        }

        match expected_scalar {
            ScalarType::I64 if array.data_type() != &DataType::Int64 => return Ok(false),
            ScalarType::F64 if array.data_type() != &DataType::Float64 => return Ok(false),
            ScalarType::Utf8 if array.data_type() != &DataType::Utf8 => return Ok(false),
            _ => {}
        }

        self.ensure(group_count)?;
        if batch.len == 0 {
            return Ok(true);
        }

        match self.kind {
            VectorizedKind::SumI64 | VectorizedKind::AvgI64 => {
                let arr = array.as_any().downcast_ref::<Int64Array>().expect("Int64Array");
                let AccStorage::Linear { sums, counts } = &mut self.storage else { unreachable!() };
                accumulate_integer_sum(sums, counts, arr.values(), arr.nulls(), mapping, filter, work)?;
            }
            VectorizedKind::SumF64 | VectorizedKind::AvgF64 => {
                let arr = array.as_any().downcast_ref::<Float64Array>().expect("Float64Array");
                let AccStorage::ExactFloat { sums, fraction_bytes } = &mut self.storage else { unreachable!() };
                let added = accumulate_exact_float_sum(sums, arr.values(), arr.nulls(), mapping, filter, work)?;
                if added > 0 {
                    *fraction_bytes = fraction_bytes.checked_add(added).ok_or_else(agg_size_error)?;
                    let bytes = sums
                        .len()
                        .checked_mul(size_of::<LinearSum>())
                        .and_then(|b| b.checked_add(*fraction_bytes))
                        .ok_or_else(agg_size_error)?;
                    let lease = Arc::get_mut(&mut self.reservation).expect("accumulator owns reservation");
                    if bytes > lease.bytes() {
                        lease.grow_to(bytes)?;
                    }
                }
            }
            VectorizedKind::MinI64 | VectorizedKind::MaxI64 => {
                let arr = array.as_any().downcast_ref::<Int64Array>().expect("Int64Array");
                let AccStorage::I64 { values, valid } = &mut self.storage else { unreachable!() };
                let is_min = self.kind == VectorizedKind::MinI64;
                accumulate_extremum_i64(values, valid, arr.values(), arr.nulls(), mapping, filter, is_min, work)?;
            }
            VectorizedKind::MinF64 | VectorizedKind::MaxF64 => {
                let arr = array.as_any().downcast_ref::<Float64Array>().expect("Float64Array");
                let AccStorage::F64 { values, valid } = &mut self.storage else { unreachable!() };
                let is_min = self.kind == VectorizedKind::MinF64;
                accumulate_extremum_f64(values, valid, arr.values(), arr.nulls(), mapping, filter, is_min, work)?;
            }
            VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8 => {
                let arr = array.as_any().downcast_ref::<StringArray>().expect("StringArray");
                let is_min = self.kind == VectorizedKind::MinUtf8;
                let AccStorage::Utf8 { values, string_bytes } = &mut self.storage else { unreachable!() };
                let delta = accumulate_extremum_utf8(values, arr, mapping, filter, is_min, work)?;
                if delta != 0 {
                    *string_bytes = (*string_bytes as isize + delta) as usize;
                    let bytes = values
                        .len()
                        .checked_mul(size_of::<Option<String>>())
                        .and_then(|b| b.checked_add(*string_bytes))
                        .ok_or_else(agg_size_error)?;
                    let lease = Arc::get_mut(&mut self.reservation).expect("accumulator owns reservation");
                    if bytes > lease.bytes() {
                        lease.grow_to(bytes)?;
                    } else {
                        lease.shrink_to(bytes)?;
                    }
                }
            }
        }
        Ok(true)
    }

    /// Losslessly converts this vectorized accumulator into `ScalarGroups` if a
    /// subsequent batch cannot take the vectorized fast path.
    pub(crate) fn into_scalar_groups(self) -> Result<ScalarGroups> {
        let len = self.len();
        let mut groups = ScalarGroups::new(&self.memory)?;
        groups.ensure(len)?;
        match (self.kind, self.storage) {
            (VectorizedKind::SumI64 | VectorizedKind::AvgI64, AccStorage::Linear { sums, counts }) => {
                let average = self.kind == VectorizedKind::AvgI64;
                for (dst, (sum, count)) in groups.values.iter_mut().zip(sums.into_iter().zip(counts)) {
                    if count != 0 {
                        if average { dst.count = count; }
                        dst.accumulator = ScalarState::linear(LinearSum::integers(sum, i128::from(count)), &self.memory)?;
                    }
                }
            }
            (VectorizedKind::SumF64 | VectorizedKind::AvgF64, AccStorage::ExactFloat { sums, .. }) => {
                let average = self.kind == VectorizedKind::AvgF64;
                for (dst, sum) in groups.values.iter_mut().zip(sums) {
                    if sum.contributors() != 0 {
                        if average { dst.count = sum.contributors() as i64; }
                        dst.accumulator = ScalarState::linear(sum, &self.memory)?;
                    }
                }
            }
            (VectorizedKind::MinI64 | VectorizedKind::MaxI64, AccStorage::I64 { values, valid }) => {
                for (dst, (v, ok)) in groups.values.iter_mut().zip(values.into_iter().zip(valid)) {
                    if ok != 0 {
                        dst.accumulator = ScalarState::I64(v);
                    }
                }
            }
            (VectorizedKind::MinF64 | VectorizedKind::MaxF64, AccStorage::F64 { values, valid }) => {
                for (dst, (v, ok)) in groups.values.iter_mut().zip(values.into_iter().zip(valid)) {
                    if ok != 0 {
                        dst.accumulator = ScalarState::F64(v);
                    }
                }
            }
            (VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8, AccStorage::Utf8 { values, .. }) => {
                for (dst, val) in groups.values.iter_mut().zip(values) {
                    if let Some(s) = val {
                        dst.accumulator = ScalarState::retain(Value::Utf8(s), &self.memory)?;
                    }
                }
            }
            _ => unreachable!(),
        }
        let _ = self.reservation;
        Ok(groups)
    }

    /// Emits the final Arrow column directly from flat accumulator buffers.
    pub(crate) fn finish(
        mut self,
        groups: usize,
        field: &PlanField,
        work: &impl BatchWork,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        self.ensure(groups)?;
        for _ in (0..groups).step_by(1024) {
            work.check_cancelled()?;
        }
        let memory = work.memory();
        match (self.kind, self.storage) {
            (VectorizedKind::SumI64, AccStorage::Linear { sums, counts }) => {
                // One narrowing per group: a signed intermediate never refuses.
                let values = sums.iter().zip(&counts)
                    .map(|(&sum, &count)| match rtdb_value::sum_total::integer_total(i128::from(count), sum) {
                        None => Ok(0),
                        Some(sum) => rtdb_value::sum_total::narrow(sum, i64::MIN.into(), i64::MAX.into())
                            .map(|sum| sum as i64).ok_or_else(overflow),
                    })
                    .collect::<Result<Vec<i64>>>()?;
                let has_null = counts.iter().any(|&count| count == 0);
                let logical = if has_null { field.data_type.clone().maybe() } else { field.data_type.clone() };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
                let nulls = has_null.then(|| NullBuffer::from_iter(counts.iter().map(|&count| count != 0)));
                let array: ArrayRef = Arc::new(Int64Array::new(ScalarBuffer::from(values), nulls));
                let charge = memory.reserve(array.get_array_memory_size().saturating_add(256))?;
                drop(self.reservation);
                Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
            }
            (VectorizedKind::AvgI64, AccStorage::Linear { sums, counts }) => {
                // The exact sum rounds once before the division, as the scalar path does.
                let values: Vec<f64> = sums.iter().zip(&counts)
                    .map(|(&sum, &count)| if count == 0 { 0.0 } else { sum as f64 / count as f64 })
                    .collect();
                let has_null = counts.iter().any(|&count| count == 0);
                let logical = if has_null { field.data_type.clone().maybe() } else { field.data_type.clone() };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
                let nulls = has_null.then(|| NullBuffer::from_iter(counts.iter().map(|&count| count != 0)));
                let array: ArrayRef = Arc::new(Float64Array::new(ScalarBuffer::from(values), nulls));
                let charge = memory.reserve(array.get_array_memory_size().saturating_add(256))?;
                drop(self.reservation);
                Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
            }
            (VectorizedKind::SumF64, AccStorage::ExactFloat { sums, .. }) => {
                let mut values = Vec::with_capacity(groups);
                let mut has_null = false;
                let mut valid = Vec::with_capacity(groups);
                for sum in &sums {
                    match sum.total() {
                        Total::Empty => {
                            has_null = true;
                            values.push(0.0);
                            valid.push(false);
                        }
                        Total::Integer(v) => {
                            values.push(v as f64);
                            valid.push(true);
                        }
                        Total::Float(v) => {
                            values.push(v);
                            valid.push(true);
                        }
                    }
                }
                let logical = if has_null { field.data_type.clone().maybe() } else { field.data_type.clone() };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
                let nulls = has_null.then(|| NullBuffer::from_iter(valid));
                let array: ArrayRef = Arc::new(Float64Array::new(ScalarBuffer::from(values), nulls));
                let charge = memory.reserve(array.get_array_memory_size().saturating_add(256))?;
                drop(self.reservation);
                Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
            }
            (VectorizedKind::AvgF64, AccStorage::ExactFloat { sums, .. }) => {
                let mut values = Vec::with_capacity(groups);
                let mut has_null = false;
                let mut valid = Vec::with_capacity(groups);
                for sum in &sums {
                    match sum.average() {
                        None => {
                            has_null = true;
                            values.push(0.0);
                            valid.push(false);
                        }
                        Some(v) => {
                            values.push(v);
                            valid.push(true);
                        }
                    }
                }
                let logical = if has_null { field.data_type.clone().maybe() } else { field.data_type.clone() };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
                let nulls = has_null.then(|| NullBuffer::from_iter(valid));
                let array: ArrayRef = Arc::new(Float64Array::new(ScalarBuffer::from(values), nulls));
                let charge = memory.reserve(array.get_array_memory_size().saturating_add(256))?;
                drop(self.reservation);
                Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
            }
            (VectorizedKind::MinI64 | VectorizedKind::MaxI64, AccStorage::I64 { values, valid }) => {
                let has_null = valid.iter().any(|&v| v == 0);
                let logical = if has_null {
                    field.data_type.clone().maybe()
                } else {
                    field.data_type.clone()
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
                let nulls = has_null.then(|| NullBuffer::from_iter(valid.iter().map(|&v| v != 0)));
                let array: ArrayRef = Arc::new(Int64Array::new(ScalarBuffer::from(values), nulls));
                let charge = memory.reserve(array.get_array_memory_size().saturating_add(256))?;
                drop(self.reservation);
                Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
            }
            (VectorizedKind::MinF64 | VectorizedKind::MaxF64, AccStorage::F64 { values, valid }) => {
                let has_null = valid.iter().any(|&v| v == 0);
                let logical = if has_null {
                    field.data_type.clone().maybe()
                } else {
                    field.data_type.clone()
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
                let nulls = has_null.then(|| NullBuffer::from_iter(valid.iter().map(|&v| v != 0)));
                let array: ArrayRef = Arc::new(Float64Array::new(ScalarBuffer::from(values), nulls));
                let charge = memory.reserve(array.get_array_memory_size().saturating_add(256))?;
                drop(self.reservation);
                Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
            }
            (VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8, AccStorage::Utf8 { values, .. }) => {
                let non_null_count = values.iter().filter(|v| v.is_some()).count();
                if non_null_count == 0 {
                    let logical = LogicalType::Null;
                    let arrow_field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
                    let array: ArrayRef = Arc::new(NullArray::new(groups));
                    let charge = memory.reserve(256)?;
                    drop(self.reservation);
                    return Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge));
                }
                let has_null = non_null_count < groups;
                let logical = if has_null {
                    LogicalType::Scalar(ScalarType::Utf8).maybe()
                } else {
                    LogicalType::Scalar(ScalarType::Utf8)
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
                let total_bytes: usize = values.iter().flatten().map(String::len).sum();
                if total_bytes > i32::MAX as usize {
                    return Err(agg_size_error());
                }
                let charge = memory.reserve(
                    total_bytes
                        .saturating_add(groups.saturating_add(1).saturating_mul(size_of::<i32>()))
                        .saturating_add(groups.div_ceil(8))
                        .saturating_add(512),
                )?;
                let mut builder = arrow_array::builder::StringBuilder::with_capacity(groups, total_bytes);
                for value in &values {
                    match value {
                        Some(s) => builder.append_value(s),
                        None => builder.append_null(),
                    }
                }
                let array: ArrayRef = Arc::new(builder.finish());
                drop(self.reservation);
                Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
            }
            _ => unreachable!(),
        }
    }

    /// Accumulates `MIN(f64)` / `MAX(f64)` while also recording the global row
    /// index (`row_offset + row`) of the winning value per group so parallel
    /// merges preserve exact first-seen NaN payloads.
    fn try_accumulate_f64_tracked(
        &mut self,
        batch: &ColumnBatch,
        argument: Option<usize>,
        mapping: GroupMapping<'_>,
        filter: Option<&PredicateSelection>,
        group_count: usize,
        row_offset: usize,
        best_rows: &mut Vec<usize>,
        work: &impl BatchWork,
    ) -> Result<bool> {
        let Some(pos) = argument else { return Ok(false); };
        let Some(Column::Arrow { array, field, logical }) = batch.columns.get(pos) else {
            return Ok(false);
        };
        if array.len() != batch.len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
            return Ok(false);
        }
        if logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing)) {
            return Ok(false);
        }
        if array.data_type() == &DataType::Null {
            self.ensure(group_count)?;
            if best_rows.len() < group_count {
                best_rows.resize(group_count, usize::MAX);
            }
            return Ok(true);
        }
        if array.data_type() != &DataType::Float64 {
            return Ok(false);
        }
        self.ensure(group_count)?;
        if best_rows.len() < group_count {
            best_rows.resize(group_count, usize::MAX);
        }
        if batch.len == 0 {
            return Ok(true);
        }
        let arr = array.as_any().downcast_ref::<Float64Array>().expect("Float64Array");
        let AccStorage::F64 { values, valid } = &mut self.storage else { unreachable!() };
        let is_min = self.kind == VectorizedKind::MinF64;
        let nulls = arr.nulls().filter(|n| n.null_count() > 0);
        let src = arr.values();
        match mapping {
            GroupMapping::Global(_) => {
                let mut best = values[0];
                let mut any = valid[0] != 0;
                let mut best_k = if any { f64_key(best) } else { 0 };
                let mut win_row = best_rows[0];
                for (row, &v) in src.iter().enumerate() {
                    work.check_cancelled_at(row)?;
                    if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                        let k = f64_key(v);
                        if !any || (is_min && k < best_k) || (!is_min && k > best_k) {
                            best = v;
                            best_k = k;
                            any = true;
                            win_row = row_offset + row;
                        }
                    }
                }
                values[0] = best;
                valid[0] = u8::from(any);
                best_rows[0] = win_row;
            }
            GroupMapping::Grouped(groups) => {
                for (row, (&v, &g)) in src.iter().zip(groups.iter()).enumerate() {
                    work.check_cancelled_at(row)?;
                    if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                        let g = g as usize;
                        if valid[g] == 0 {
                            values[g] = v;
                            valid[g] = 1;
                            best_rows[g] = row_offset + row;
                        } else {
                            let k = f64_key(v);
                            let cur = f64_key(values[g]);
                            if (is_min && k < cur) || (!is_min && k > cur) {
                                values[g] = v;
                                best_rows[g] = row_offset + row;
                            }
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /// Deterministically merges a worker's partial accumulator `other` into
    /// `self`, mapping each local group `lgid` via `id_map` (or `0 -> 0` when
    /// `id_map` is `None` for global aggregates).
    pub(crate) fn merge_from(
        &mut self,
        other: Self,
        id_map: Option<&[u32]>,
        dst_groups: usize,
        mut f64_tie: Option<(&mut [usize], &[usize])>,
    ) -> Result<()> {
        debug_assert_eq!(self.kind, other.kind);
        self.ensure(dst_groups)?;
        match (&mut self.storage, other.storage) {
            (
                AccStorage::Linear { sums, counts },
                AccStorage::Linear { sums: src_sums, counts: src_counts },
            ) => {
                for (lgid, (s, c)) in src_sums.into_iter().zip(src_counts).enumerate() {
                    if c == 0 {
                        continue;
                    }
                    let g = id_map.map_or(lgid, |m| m[lgid] as usize);
                    sums[g] = sums[g].wrapping_add(s);
                    counts[g] = counts[g].wrapping_add(c);
                }
            }
            (
                AccStorage::ExactFloat { sums, fraction_bytes },
                AccStorage::ExactFloat { sums: src_sums, .. },
            ) => {
                let mut added_bytes = 0usize;
                for (lgid, s) in src_sums.into_iter().enumerate() {
                    if s.contributors() == 0 {
                        continue;
                    }
                    let g = id_map.map_or(lgid, |m| m[lgid] as usize);
                    let before = sums[g].retained_bytes();
                    sums[g].merge(&s);
                    let after = sums[g].retained_bytes();
                    if after > before {
                        added_bytes = added_bytes.saturating_add(after - before);
                    }
                }
                if added_bytes > 0 {
                    *fraction_bytes = fraction_bytes.checked_add(added_bytes).ok_or_else(agg_size_error)?;
                    let bytes = sums
                        .len()
                        .checked_mul(size_of::<LinearSum>())
                        .and_then(|b| b.checked_add(*fraction_bytes))
                        .ok_or_else(agg_size_error)?;
                    let lease = Arc::get_mut(&mut self.reservation).expect("accumulator owns reservation");
                    if bytes > lease.bytes() {
                        lease.grow_to(bytes)?;
                    }
                }
            }
            (
                AccStorage::I64 { values, valid },
                AccStorage::I64 { values: src_vals, valid: src_valid },
            ) => {
                let is_min = self.kind == VectorizedKind::MinI64;
                for (lgid, (v, ok)) in src_vals.into_iter().zip(src_valid).enumerate() {
                    if ok == 0 {
                        continue;
                    }
                    let g = id_map.map_or(lgid, |m| m[lgid] as usize);
                    if valid[g] == 0 || (is_min && v < values[g]) || (!is_min && v > values[g]) {
                        values[g] = v;
                        valid[g] = 1;
                    }
                }
            }
            (
                AccStorage::F64 { values, valid },
                AccStorage::F64 { values: src_vals, valid: src_valid },
            ) => {
                let is_min = self.kind == VectorizedKind::MinF64;
                for (lgid, (v, ok)) in src_vals.into_iter().zip(src_valid).enumerate() {
                    if ok == 0 {
                        continue;
                    }
                    let g = id_map.map_or(lgid, |m| m[lgid] as usize);
                    let src_row = f64_tie.as_ref().map_or(usize::MAX, |(_, sr)| sr[lgid]);
                    if valid[g] == 0 {
                        values[g] = v;
                        valid[g] = 1;
                        if let Some((dst_rows, _)) = &mut f64_tie {
                            dst_rows[g] = src_row;
                        }
                    } else {
                        let k = f64_key(v);
                        let cur = f64_key(values[g]);
                        let beats = (is_min && k < cur)
                            || (!is_min && k > cur)
                            || (k == cur && f64_tie.as_ref().is_some_and(|(dr, _)| src_row < dr[g]));
                        if beats {
                            values[g] = v;
                            if let Some((dst_rows, _)) = &mut f64_tie {
                                dst_rows[g] = src_row;
                            }
                        }
                    }
                }
            }
            (
                AccStorage::Utf8 { values, string_bytes },
                AccStorage::Utf8 { values: src_vals, .. },
            ) => {
                let is_min = self.kind == VectorizedKind::MinUtf8;
                let mut byte_delta = 0isize;
                for (lgid, candidate) in src_vals.into_iter().enumerate() {
                    let Some(cand) = candidate else { continue; };
                    let g = id_map.map_or(lgid, |m| m[lgid] as usize);
                    let beats = match &values[g] {
                        None => true,
                        Some(prev) => {
                            if is_min {
                                cand.as_bytes() < prev.as_bytes()
                            } else {
                                cand.as_bytes() > prev.as_bytes()
                            }
                        }
                    };
                    if beats {
                        let old_len = values[g].as_ref().map_or(0, String::len) as isize;
                        let new_len = cand.len() as isize;
                        values[g] = Some(cand);
                        byte_delta += new_len - old_len;
                    }
                }
                if byte_delta != 0 {
                    *string_bytes = (*string_bytes as isize + byte_delta) as usize;
                    let bytes = values
                        .len()
                        .checked_mul(size_of::<Option<String>>())
                        .and_then(|b| b.checked_add(*string_bytes))
                        .ok_or_else(agg_size_error)?;
                    let lease = Arc::get_mut(&mut self.reservation).expect("accumulator owns reservation");
                    if bytes > lease.bytes() {
                        lease.grow_to(bytes)?;
                    } else {
                        lease.shrink_to(bytes)?;
                    }
                }
            }
            _ => unreachable!(),
        }
        drop(other.reservation);
        Ok(())
    }
}

/// Adds each selected non-null float into `LinearSum` exact superaccumulators
/// and returns the total newly allocated `ExactSum` fraction bytes.
fn accumulate_exact_float_sum(
    sums: &mut [LinearSum],
    values: &[f64],
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
) -> Result<usize> {
    let nulls = nulls.filter(|n| n.null_count() > 0);
    let admitted = |row: usize| filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row));
    let mut added_bytes = 0usize;
    match mapping {
        GroupMapping::Global(_) => {
            let before = sums[0].retained_bytes();
            for (row, &v) in values.iter().enumerate() {
                work.check_cancelled_at(row)?;
                if admitted(row) {
                    sums[0].add_float(v, 1);
                }
            }
            let after = sums[0].retained_bytes();
            if after > before {
                added_bytes = added_bytes.saturating_add(after - before);
            }
        }
        GroupMapping::Grouped(groups) => {
            for (row, (&v, &g)) in values.iter().zip(groups.iter()).enumerate() {
                work.check_cancelled_at(row)?;
                if admitted(row) {
                    let g = g as usize;
                    let before = sums[g].retained_bytes();
                    sums[g].add_float(v, 1);
                    let after = sums[g].retained_bytes();
                    if after > before {
                        added_bytes = added_bytes.saturating_add(after - before);
                    }
                }
            }
        }
    }
    Ok(added_bytes)
}

// ============================================================================
// Tight primitive-slice accumulation loops
// ============================================================================

fn overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

/// Adds each selected non-null value exactly and counts it.
fn accumulate_integer_sum(
    sums: &mut [i128],
    counts: &mut [i64],
    values: &[i64],
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
) -> Result<()> {
    let nulls = nulls.filter(|n| n.null_count() > 0);
    let admitted = |row: usize| filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row));
    match mapping {
        GroupMapping::Global(_) => {
            let (mut sum, mut count) = (sums[0], counts[0]);
            for (row, &v) in values.iter().enumerate() {
                work.check_cancelled_at(row)?;
                if admitted(row) {
                    sum = sum.wrapping_add(i128::from(v));
                    count += 1;
                }
            }
            sums[0] = sum;
            counts[0] = count;
        }
        GroupMapping::Grouped(groups) => {
            for (row, (&v, &g)) in values.iter().zip(groups.iter()).enumerate() {
                work.check_cancelled_at(row)?;
                if admitted(row) {
                    let g = g as usize;
                    sums[g] = sums[g].wrapping_add(i128::from(v));
                    counts[g] += 1;
                }
            }
        }
    }
    Ok(())
}

fn accumulate_extremum_i64(
    out: &mut [i64],
    valid: &mut [u8],
    values: &[i64],
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    is_min: bool,
    work: &impl BatchWork,
) -> Result<()> {
    let nulls = nulls.filter(|n| n.null_count() > 0);
    match mapping {
        GroupMapping::Global(_) => match (filter, nulls) {
            (None, None) => {
                let mut best = if valid[0] != 0 {
                    out[0]
                } else {
                    valid[0] = 1;
                    values[0]
                };
                if is_min {
                    for chunk in values.chunks(1024) {
                        work.check_cancelled()?;
                        let mut local = best;
                        for &v in chunk {
                            if v < local {
                                local = v;
                            }
                        }
                        best = local;
                    }
                } else {
                    for chunk in values.chunks(1024) {
                        work.check_cancelled()?;
                        let mut local = best;
                        for &v in chunk {
                            if v > local {
                                local = v;
                            }
                        }
                        best = local;
                    }
                }
                out[0] = best;
            }
            _ => {
                let mut best = out[0];
                let mut any = valid[0] != 0;
                for (row, &v) in values.iter().enumerate() {
                    work.check_cancelled_at(row)?;
                    if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                        if !any || (is_min && v < best) || (!is_min && v > best) {
                            best = v;
                            any = true;
                        }
                    }
                }
                out[0] = best;
                valid[0] = u8::from(any);
            }
        },
        GroupMapping::Grouped(groups) => match (filter, nulls) {
            (None, None) => {
                if is_min {
                    for (row, (&v, &g)) in values.iter().zip(groups.iter()).enumerate() {
                        work.check_cancelled_at(row)?;
                        let g = g as usize;
                        if valid[g] == 0 || v < out[g] {
                            out[g] = v;
                            valid[g] = 1;
                        }
                    }
                } else {
                    for (row, (&v, &g)) in values.iter().zip(groups.iter()).enumerate() {
                        work.check_cancelled_at(row)?;
                        let g = g as usize;
                        if valid[g] == 0 || v > out[g] {
                            out[g] = v;
                            valid[g] = 1;
                        }
                    }
                }
            }
            _ => {
                for (row, (&v, &g)) in values.iter().zip(groups.iter()).enumerate() {
                    work.check_cancelled_at(row)?;
                    if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                        let g = g as usize;
                        if valid[g] == 0 || (is_min && v < out[g]) || (!is_min && v > out[g]) {
                            out[g] = v;
                            valid[g] = 1;
                        }
                    }
                }
            }
        },
    }
    Ok(())
}

fn accumulate_extremum_f64(
    out: &mut [f64],
    valid: &mut [u8],
    values: &[f64],
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    is_min: bool,
    work: &impl BatchWork,
) -> Result<()> {
    let nulls = nulls.filter(|n| n.null_count() > 0);
    // Uses `f64_key` which matches `rtdb_value::value::float_order` (`-0.0 < +0.0`, `+inf < NaN`).
    // Strictly less / strictly greater ensures first-seen NaN payload is preserved identically.
    match mapping {
        GroupMapping::Global(_) => match (filter, nulls) {
            (None, None) => {
                let mut best = if valid[0] != 0 {
                    out[0]
                } else {
                    valid[0] = 1;
                    values[0]
                };
                let mut best_k = f64_key(best);
                if is_min {
                    for (row, &v) in values.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        let k = f64_key(v);
                        if k < best_k {
                            best = v;
                            best_k = k;
                        }
                    }
                } else {
                    for (row, &v) in values.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        let k = f64_key(v);
                        if k > best_k {
                            best = v;
                            best_k = k;
                        }
                    }
                }
                out[0] = best;
            }
            _ => {
                let mut best = out[0];
                let mut best_k = if valid[0] != 0 { f64_key(best) } else { 0 };
                let mut any = valid[0] != 0;
                for (row, &v) in values.iter().enumerate() {
                    work.check_cancelled_at(row)?;
                    if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                        let k = f64_key(v);
                        if !any || (is_min && k < best_k) || (!is_min && k > best_k) {
                            best = v;
                            best_k = k;
                            any = true;
                        }
                    }
                }
                out[0] = best;
                valid[0] = u8::from(any);
            }
        },
        GroupMapping::Grouped(groups) => match (filter, nulls) {
            (None, None) => {
                for (row, (&v, &g)) in values.iter().zip(groups.iter()).enumerate() {
                    work.check_cancelled_at(row)?;
                    let g = g as usize;
                    if valid[g] == 0 {
                        out[g] = v;
                        valid[g] = 1;
                    } else {
                        let k = f64_key(v);
                        let cur = f64_key(out[g]);
                        if (is_min && k < cur) || (!is_min && k > cur) {
                            out[g] = v;
                        }
                    }
                }
            }
            _ => {
                for (row, (&v, &g)) in values.iter().zip(groups.iter()).enumerate() {
                    work.check_cancelled_at(row)?;
                    if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                        let g = g as usize;
                        if valid[g] == 0 {
                            out[g] = v;
                            valid[g] = 1;
                        } else {
                            let k = f64_key(v);
                            let cur = f64_key(out[g]);
                            if (is_min && k < cur) || (!is_min && k > cur) {
                                out[g] = v;
                            }
                        }
                    }
                }
            }
        },
    }
    Ok(())
}

/// Returns net delta in retained string bytes across all groups.
fn accumulate_extremum_utf8(
    out: &mut [Option<String>],
    arr: &StringArray,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    is_min: bool,
    work: &impl BatchWork,
) -> Result<isize> {
    let nulls = arr.nulls().filter(|n| n.null_count() > 0);
    let mut byte_delta = 0isize;
    match mapping {
        GroupMapping::Global(_) => {
            // Track best borrowed slice across the entire batch so we allocate at most once per batch.
            let mut best: Option<&str> = out[0].as_deref();
            let mut updated = false;
            for row in 0..arr.len() {
                work.check_cancelled_at(row)?;
                if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                    let candidate = arr.value(row);
                    let beats = match best {
                        None => true,
                        Some(prev) => {
                            if is_min {
                                candidate.as_bytes() < prev.as_bytes()
                            } else {
                                candidate.as_bytes() > prev.as_bytes()
                            }
                        }
                    };
                    if beats {
                        best = Some(candidate);
                        updated = true;
                    }
                }
            }
            if updated && let Some(winner) = best {
                let old_len = out[0].as_ref().map_or(0, String::len) as isize;
                let new_len = winner.len() as isize;
                out[0] = Some(winner.to_owned());
                byte_delta += new_len - old_len;
            }
        }
        GroupMapping::Grouped(groups) => {
            for (row, &g) in groups.iter().enumerate() {
                work.check_cancelled_at(row)?;
                if filter.is_none_or(|s| s.contains(row)) && nulls.is_none_or(|n| n.is_valid(row)) {
                    let g = g as usize;
                    let candidate = arr.value(row);
                    let beats = match &out[g] {
                        None => true,
                        Some(prev) => {
                            if is_min {
                                candidate.as_bytes() < prev.as_bytes()
                            } else {
                                candidate.as_bytes() > prev.as_bytes()
                            }
                        }
                    };
                    if beats {
                        let old_len = out[g].as_ref().map_or(0, String::len) as isize;
                        let new_len = candidate.len() as isize;
                        out[g] = Some(candidate.to_owned());
                        byte_delta += new_len - old_len;
                    }
                }
            }
        }
    }
    Ok(byte_delta)
}

// ============================================================================
// Part 3: Vectorized Primitive GROUP BY Key Table
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq)]
enum GroupKeySpec {
    I64,
    Timestamp { unit: TimeUnit, timezone: String },
    Bool,
    Utf8,
}

impl GroupKeySpec {
    fn from_logical(ty: &LogicalType) -> Option<Self> {
        match without_nullability(ty) {
            LogicalType::Scalar(ScalarType::I64) => Some(Self::I64),
            LogicalType::Scalar(ScalarType::Bool) => Some(Self::Bool),
            LogicalType::Scalar(ScalarType::Utf8) => Some(Self::Utf8),
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(tz) }) => {
                Some(Self::Timestamp { unit: *unit, timezone: tz.clone() })
            }
            _ => None,
        }
    }

    fn logical_type(&self, has_nulls: bool) -> LogicalType {
        let base = match self {
            Self::I64 => LogicalType::Scalar(ScalarType::I64),
            Self::Bool => LogicalType::Scalar(ScalarType::Bool),
            Self::Utf8 => LogicalType::Scalar(ScalarType::Utf8),
            Self::Timestamp { unit, timezone } => {
                LogicalType::Scalar(ScalarType::Timestamp { unit: *unit, timezone: Some(timezone.clone()) })
            }
        };
        if has_nulls { base.maybe() } else { base }
    }
}

#[derive(Clone, Copy)]
enum BatchKeyCol<'a> {
    AllNull,
    I64(&'a [i64], Option<&'a NullBuffer>),
    Bool(&'a BooleanArray),
    Utf8(&'a StringArray),
}

impl<'a> BatchKeyCol<'a> {
    fn bind(col: &'a Column, len: usize, spec: &GroupKeySpec) -> Option<Self> {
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
            GroupKeySpec::I64 => {
                if array.data_type() != &DataType::Int64 {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::I64) {
                    return None;
                }
                let arr = array.as_any().downcast_ref::<Int64Array>()?;
                Some(Self::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0)))
            }
            GroupKeySpec::Timestamp { unit, .. } => {
                let expected_unit = match unit {
                    TimeUnit::Second => ArrowTimeUnit::Second,
                    TimeUnit::Millisecond => ArrowTimeUnit::Millisecond,
                    TimeUnit::Microsecond => ArrowTimeUnit::Microsecond,
                    TimeUnit::Nanosecond => ArrowTimeUnit::Nanosecond,
                };
                match array.data_type() {
                    DataType::Timestamp(u, Some(_)) if *u == expected_unit => {}
                    _ => return None,
                }
                if let Some(l) = logical {
                    match without_nullability(l) {
                        LogicalType::Scalar(ScalarType::Timestamp { unit: lu, timezone: Some(_) })
                            if lu == unit => {}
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
            GroupKeySpec::Bool => {
                if array.data_type() != &DataType::Boolean {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::Bool) {
                    return None;
                }
                Some(Self::Bool(array.as_any().downcast_ref::<BooleanArray>()?))
            }
            GroupKeySpec::Utf8 => {
                if array.data_type() != &DataType::Utf8 {
                    return None;
                }
                if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::Utf8) {
                    return None;
                }
                Some(Self::Utf8(array.as_any().downcast_ref::<StringArray>()?))
            }
        }
    }
}

#[inline]
fn hash_i64(v: i64) -> u64 {
    let mut x = v as u64;
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^ (h >> 33)
}

#[inline]
fn combine_hash(h: u64, k: u64) -> u64 {
    h.rotate_left(5).wrapping_mul(0x517c_c1b7_2722_0a95) ^ k
}

enum KeyColStorage {
    I64 {
        spec: GroupKeySpec,
        values: Vec<i64>,
        valid: Vec<u8>,
        has_nulls: bool,
    },
    Bool {
        values: Vec<u8>, // 0 = false, 1 = true, 2 = null
        has_nulls: bool,
    },
    Utf8 {
        bytes: Vec<u8>,
        offsets: Vec<i32>,
        valid: Vec<u8>,
        has_nulls: bool,
    },
}

impl KeyColStorage {
    fn new(spec: GroupKeySpec) -> Self {
        match spec {
            GroupKeySpec::I64 | GroupKeySpec::Timestamp { .. } => Self::I64 {
                spec,
                values: Vec::new(),
                valid: Vec::new(),
                has_nulls: false,
            },
            GroupKeySpec::Bool => Self::Bool { values: Vec::new(), has_nulls: false },
            GroupKeySpec::Utf8 => Self::Utf8 {
                bytes: Vec::new(),
                offsets: vec![0],
                valid: Vec::new(),
                has_nulls: false,
            },
        }
    }

    #[inline]
    fn matches(&self, gid: usize, col: &BatchKeyCol<'_>, row: usize) -> bool {
        match (self, col) {
            (Self::I64 { valid, .. }, BatchKeyCol::AllNull) => valid[gid] == 0,
            (Self::I64 { values, valid, .. }, BatchKeyCol::I64(src, nulls)) => {
                let row_valid = nulls.is_none_or(|n| n.is_valid(row));
                if !row_valid {
                    valid[gid] == 0
                } else {
                    valid[gid] != 0 && values[gid] == src[row]
                }
            }
            (Self::Bool { values, .. }, BatchKeyCol::AllNull) => values[gid] == 2,
            (Self::Bool { values, .. }, BatchKeyCol::Bool(arr)) => {
                if arr.is_null(row) {
                    values[gid] == 2
                } else {
                    values[gid] == u8::from(arr.value(row))
                }
            }
            (Self::Utf8 { valid, .. }, BatchKeyCol::AllNull) => valid[gid] == 0,
            (Self::Utf8 { bytes, offsets, valid, .. }, BatchKeyCol::Utf8(arr)) => {
                if arr.is_null(row) {
                    valid[gid] == 0
                } else if valid[gid] == 0 {
                    false
                } else {
                    let start = offsets[gid] as usize;
                    let end = offsets[gid + 1] as usize;
                    &bytes[start..end] == arr.value(row).as_bytes()
                }
            }
            _ => false,
        }
    }

    fn push(&mut self, col: &BatchKeyCol<'_>, row: usize) -> Result<()> {
        match (self, col) {
            (Self::I64 { values, valid, has_nulls, .. }, BatchKeyCol::AllNull) => {
                values.push(0);
                valid.push(0);
                *has_nulls = true;
            }
            (Self::I64 { values, valid, has_nulls, .. }, BatchKeyCol::I64(src, nulls)) => {
                if nulls.is_none_or(|n| n.is_valid(row)) {
                    values.push(src[row]);
                    valid.push(1);
                } else {
                    values.push(0);
                    valid.push(0);
                    *has_nulls = true;
                }
            }
            (Self::Bool { values, has_nulls }, BatchKeyCol::AllNull) => {
                values.push(2);
                *has_nulls = true;
            }
            (Self::Bool { values, has_nulls }, BatchKeyCol::Bool(arr)) => {
                if arr.is_null(row) {
                    values.push(2);
                    *has_nulls = true;
                } else {
                    values.push(u8::from(arr.value(row)));
                }
            }
            (Self::Utf8 { bytes, offsets, valid, has_nulls }, BatchKeyCol::AllNull) => {
                offsets.push(bytes.len() as i32);
                valid.push(0);
                *has_nulls = true;
            }
            (Self::Utf8 { bytes, offsets, valid, has_nulls }, BatchKeyCol::Utf8(arr)) => {
                if arr.is_null(row) {
                    offsets.push(bytes.len() as i32);
                    valid.push(0);
                    *has_nulls = true;
                } else {
                    let s = arr.value(row).as_bytes();
                    let next = bytes.len().checked_add(s.len()).ok_or_else(agg_size_error)?;
                    if next > i32::MAX as usize {
                        return Err(agg_size_error());
                    }
                    bytes.extend_from_slice(s);
                    offsets.push(next as i32);
                    valid.push(1);
                }
            }
            _ => unreachable!(),
        }
        Ok(())
    }

    #[inline]
    fn hash_at(&self, gid: usize) -> u64 {
        match self {
            Self::I64 { values, valid, .. } => {
                if valid[gid] == 0 {
                    0x9e37_79b9_7f4a_7c15u64
                } else {
                    hash_i64(values[gid])
                }
            }
            Self::Bool { values, .. } => match values[gid] {
                0 => 0x1319_8a2e_0370_7344u64,
                1 => 0x243f_6a88_85a3_08d3u64,
                _ => 0x9e37_79b9_7f4a_7c15u64,
            },
            Self::Utf8 { bytes, offsets, valid, .. } => {
                if valid[gid] == 0 {
                    0x9e37_79b9_7f4a_7c15u64
                } else {
                    let start = offsets[gid] as usize;
                    let end = offsets[gid + 1] as usize;
                    hash_bytes(&bytes[start..end])
                }
            }
        }
    }

    #[inline]
    fn matches_storage(&self, gid: usize, other: &Self, other_gid: usize) -> bool {
        match (self, other) {
            (
                Self::I64 { values, valid, .. },
                Self::I64 { values: o_values, valid: o_valid, .. },
            ) => {
                if o_valid[other_gid] == 0 {
                    valid[gid] == 0
                } else {
                    valid[gid] != 0 && values[gid] == o_values[other_gid]
                }
            }
            (Self::Bool { values, .. }, Self::Bool { values: o_values, .. }) => {
                values[gid] == o_values[other_gid]
            }
            (
                Self::Utf8 { bytes, offsets, valid, .. },
                Self::Utf8 { bytes: o_bytes, offsets: o_offsets, valid: o_valid, .. },
            ) => {
                if o_valid[other_gid] == 0 {
                    valid[gid] == 0
                } else if valid[gid] == 0 {
                    false
                } else {
                    let s1 = offsets[gid] as usize;
                    let e1 = offsets[gid + 1] as usize;
                    let s2 = o_offsets[other_gid] as usize;
                    let e2 = o_offsets[other_gid + 1] as usize;
                    bytes[s1..e1] == o_bytes[s2..e2]
                }
            }
            _ => false,
        }
    }

    fn push_from_storage(&mut self, other: &Self, other_gid: usize) -> Result<()> {
        match (self, other) {
            (
                Self::I64 { values, valid, has_nulls, .. },
                Self::I64 { values: o_values, valid: o_valid, .. },
            ) => {
                if o_valid[other_gid] != 0 {
                    values.push(o_values[other_gid]);
                    valid.push(1);
                } else {
                    values.push(0);
                    valid.push(0);
                    *has_nulls = true;
                }
            }
            (Self::Bool { values, has_nulls }, Self::Bool { values: o_values, .. }) => {
                let v = o_values[other_gid];
                values.push(v);
                if v == 2 {
                    *has_nulls = true;
                }
            }
            (
                Self::Utf8 { bytes, offsets, valid, has_nulls },
                Self::Utf8 { bytes: o_bytes, offsets: o_offsets, valid: o_valid, .. },
            ) => {
                if o_valid[other_gid] == 0 {
                    offsets.push(bytes.len() as i32);
                    valid.push(0);
                    *has_nulls = true;
                } else {
                    let s2 = o_offsets[other_gid] as usize;
                    let e2 = o_offsets[other_gid + 1] as usize;
                    let slice = &o_bytes[s2..e2];
                    let next = bytes.len().checked_add(slice.len()).ok_or_else(agg_size_error)?;
                    if next > i32::MAX as usize {
                        return Err(agg_size_error());
                    }
                    bytes.extend_from_slice(slice);
                    offsets.push(next as i32);
                    valid.push(1);
                }
            }
            _ => unreachable!(),
        }
        Ok(())
    }

    fn retained_bytes(&self) -> usize {
        match self {
            Self::I64 { values, valid, .. } => {
                values.capacity().saturating_mul(size_of::<i64>())
                    .saturating_add(valid.capacity())
            }
            Self::Bool { values, .. } => values.capacity(),
            Self::Utf8 { bytes, offsets, valid, .. } => {
                bytes.capacity()
                    .saturating_add(offsets.capacity().saturating_mul(size_of::<i32>()))
                    .saturating_add(valid.capacity())
            }
        }
    }

    fn into_column(self, name: &str, declared: &LogicalType) -> Result<Column> {
        match self {
            Self::I64 { spec, values, valid, has_nulls } => {
                let logical = if has_nulls {
                    declared.clone().maybe()
                } else {
                    spec.logical_type(false)
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(name, &logical)?);
                let nulls = has_nulls.then(|| NullBuffer::from_iter(valid.iter().map(|&v| v != 0)));
                let array: ArrayRef = match spec {
                    GroupKeySpec::I64 => Arc::new(Int64Array::new(ScalarBuffer::from(values), nulls)),
                    GroupKeySpec::Timestamp { unit, timezone } => {
                        let tz: Arc<str> = Arc::from(timezone);
                        match unit {
                            TimeUnit::Second => Arc::new(
                                TimestampSecondArray::new(ScalarBuffer::from(values), nulls).with_timezone(tz),
                            ),
                            TimeUnit::Millisecond => Arc::new(
                                TimestampMillisecondArray::new(ScalarBuffer::from(values), nulls).with_timezone(tz),
                            ),
                            TimeUnit::Microsecond => Arc::new(
                                TimestampMicrosecondArray::new(ScalarBuffer::from(values), nulls).with_timezone(tz),
                            ),
                            TimeUnit::Nanosecond => Arc::new(
                                TimestampNanosecondArray::new(ScalarBuffer::from(values), nulls).with_timezone(tz),
                            ),
                        }
                    }
                    _ => unreachable!(),
                };
                Ok(Column::Arrow { array, field: arrow_field, logical: Some(logical) })
            }
            Self::Bool { values, has_nulls } => {
                let logical = if has_nulls {
                    declared.clone().maybe()
                } else {
                    LogicalType::Scalar(ScalarType::Bool)
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(name, &logical)?);
                let mut bits = BooleanBufferBuilder::new(values.len());
                for &v in &values {
                    bits.append(v == 1);
                }
                let nulls = has_nulls.then(|| NullBuffer::from_iter(values.iter().map(|&v| v != 2)));
                let array: ArrayRef = Arc::new(BooleanArray::new(bits.finish(), nulls));
                Ok(Column::Arrow { array, field: arrow_field, logical: Some(logical) })
            }
            Self::Utf8 { bytes, offsets, valid, has_nulls } => {
                let logical = if has_nulls {
                    declared.clone().maybe()
                } else {
                    LogicalType::Scalar(ScalarType::Utf8)
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(name, &logical)?);
                let nulls = has_nulls.then(|| NullBuffer::from_iter(valid.iter().map(|&v| v != 0)));
                let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
                let array: ArrayRef = Arc::new(StringArray::new(offsets, Buffer::from_vec(bytes), nulls));
                Ok(Column::Arrow { array, field: arrow_field, logical: Some(logical) })
            }
        }
    }
}

enum TableBackend {
    SingleI64 {
        spec: GroupKeySpec,
        keys: Vec<i64>,
        null_group: Option<u32>,
        slots: Vec<u32>, // u32::MAX = empty, else group_id
        mask: usize,
    },
    SingleBool {
        slots: [Option<u32>; 3], // 0=false, 1=true, 2=null
        order: Vec<u8>,          // 0=false, 1=true, 2=null
    },
    SingleUtf8 {
        bytes: Vec<u8>,
        offsets: Vec<i32>,
        null_group: Option<u32>,
        slots: Vec<(u32, u32)>, // (hash32, group_id), group_id == u32::MAX means empty
        mask: usize,
    },
    Multi {
        cols: Vec<KeyColStorage>,
        slots: Vec<(u32, u32)>,
        mask: usize,
        len: usize,
    },
}

/// Compact, `MemoryBudget`-accounted hash table mapping primitive single-column
/// and multi-column `GROUP BY` keys directly to `group_id: u32` in first-seen order.
pub(crate) struct VectorizedGroupTable {
    specs: Vec<GroupKeySpec>,
    backend: TableBackend,
    memory: Arc<MemoryBudget>,
    reservation: Arc<MemoryReservation>,
}

const EMPTY_SLOT: u32 = u32::MAX;
const INITIAL_SLOTS: usize = 64;

impl VectorizedGroupTable {
    /// Returns `Some(Ok(table))` when every key column in `key_schema` is a
    /// supported primitive type (`Int64`, `Utf8`, `Boolean`, zoned `Timestamp`).
    pub(crate) fn try_new(
        key_schema: &rtdb_plan::Schema,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if key_schema.fields().is_empty() {
            return Ok(None);
        }
        let mut specs = Vec::with_capacity(key_schema.fields().len());
        for field in key_schema.fields() {
            let Some(spec) = GroupKeySpec::from_logical(&field.data_type) else {
                return Ok(None);
            };
            specs.push(spec);
        }

        let backend = match specs.as_slice() {
            [spec @ (GroupKeySpec::I64 | GroupKeySpec::Timestamp { .. })] => {
                TableBackend::SingleI64 {
                    spec: spec.clone(),
                    keys: Vec::new(),
                    null_group: None,
                    slots: vec![EMPTY_SLOT; INITIAL_SLOTS],
                    mask: INITIAL_SLOTS - 1,
                }
            }
            [GroupKeySpec::Bool] => TableBackend::SingleBool {
                slots: [None; 3],
                order: Vec::with_capacity(3),
            },
            [GroupKeySpec::Utf8] => TableBackend::SingleUtf8 {
                bytes: Vec::new(),
                offsets: vec![0],
                null_group: None,
                slots: vec![(0, EMPTY_SLOT); INITIAL_SLOTS],
                mask: INITIAL_SLOTS - 1,
            },
            _ => TableBackend::Multi {
                cols: specs.iter().cloned().map(KeyColStorage::new).collect(),
                slots: vec![(0, EMPTY_SLOT); INITIAL_SLOTS],
                mask: INITIAL_SLOTS - 1,
                len: 0,
            },
        };

        let initial_bytes = Self::backend_bytes(&backend);
        let Some(reservation) = memory.try_reserve(initial_bytes) else {
            return Ok(None);
        };
        Ok(Some(Self { specs, backend, memory: Arc::clone(memory), reservation }))
    }

    pub(crate) fn len(&self) -> usize {
        match &self.backend {
            TableBackend::SingleI64 { keys, .. } => keys.len(),
            TableBackend::SingleBool { order, .. } => order.len(),
            TableBackend::SingleUtf8 { offsets, .. } => offsets.len() - 1,
            TableBackend::Multi { len, .. } => *len,
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        Self::backend_bytes(&self.backend)
    }

    pub(crate) fn new_empty_like(&self) -> Result<Option<Self>> {
        let backend = match self.specs.as_slice() {
            [spec @ (GroupKeySpec::I64 | GroupKeySpec::Timestamp { .. })] => {
                TableBackend::SingleI64 {
                    spec: spec.clone(),
                    keys: Vec::new(),
                    null_group: None,
                    slots: vec![EMPTY_SLOT; INITIAL_SLOTS],
                    mask: INITIAL_SLOTS - 1,
                }
            }
            [GroupKeySpec::Bool] => TableBackend::SingleBool {
                slots: [None; 3],
                order: Vec::with_capacity(3),
            },
            [GroupKeySpec::Utf8] => TableBackend::SingleUtf8 {
                bytes: Vec::new(),
                offsets: vec![0],
                null_group: None,
                slots: vec![(0, EMPTY_SLOT); INITIAL_SLOTS],
                mask: INITIAL_SLOTS - 1,
            },
            _ => TableBackend::Multi {
                cols: self.specs.iter().cloned().map(KeyColStorage::new).collect(),
                slots: vec![(0, EMPTY_SLOT); INITIAL_SLOTS],
                mask: INITIAL_SLOTS - 1,
                len: 0,
            },
        };
        let initial_bytes = Self::backend_bytes(&backend);
        let Some(reservation) = self.memory.try_reserve(initial_bytes) else {
            return Ok(None);
        };
        Ok(Some(Self {
            specs: self.specs.clone(),
            backend,
            memory: Arc::clone(&self.memory),
            reservation,
        }))
    }

    pub(crate) fn can_bind_batch(&self, batch: &ColumnBatch, group_positions: &[usize]) -> bool {
        if group_positions.len() != self.specs.len() {
            return false;
        }
        group_positions
            .iter()
            .zip(&self.specs)
            .all(|(&pos, spec)| batch.columns.get(pos).and_then(|c| BatchKeyCol::bind(c, batch.len, spec)).is_some())
    }

    /// Inserts group `src_gid` from another `VectorizedGroupTable` with identical
    /// key specs into `self`, returning its global `group_id`.
    pub(crate) fn insert_from_table(&mut self, src: &Self, src_gid: usize) -> Result<usize> {
        match (&mut self.backend, &src.backend) {
            (
                TableBackend::SingleI64 { keys, null_group, slots, mask, .. },
                TableBackend::SingleI64 { keys: s_keys, null_group: s_null, .. },
            ) => {
                if *s_null == Some(src_gid as u32) {
                    if let Some(gid) = *null_group {
                        return Ok(gid as usize);
                    }
                    let gid = keys.len();
                    if gid >= i32::MAX as usize {
                        return Err(invalid(
                            crate::errors::GROUP_COUNT,
                            "Aggregate group count exceeds the reference vector limit",
                        ));
                    }
                    keys.push(0);
                    *null_group = Some(gid as u32);
                    return Ok(gid);
                }
                let val = s_keys[src_gid];
                let mut idx = (hash_i64(val) as usize) & *mask;
                loop {
                    let slot = slots[idx];
                    if slot == EMPTY_SLOT {
                        break;
                    }
                    if keys[slot as usize] == val {
                        return Ok(slot as usize);
                    }
                    idx = (idx + 1) & *mask;
                }
                let gid = keys.len();
                if gid >= i32::MAX as usize {
                    return Err(invalid(
                        crate::errors::GROUP_COUNT,
                        "Aggregate group count exceeds the reference vector limit",
                    ));
                }
                keys.push(val);
                slots[idx] = gid as u32;
                if keys.len() * 10 >= slots.len() * 7 {
                    rehash_i64(keys, *null_group, slots, mask, &self.memory)?;
                }
                Ok(gid)
            }
            (
                TableBackend::SingleBool { slots, order },
                TableBackend::SingleBool { order: s_order, .. },
            ) => {
                let bucket = s_order[src_gid] as usize;
                if let Some(gid) = slots[bucket] {
                    return Ok(gid as usize);
                }
                let gid = order.len();
                order.push(bucket as u8);
                slots[bucket] = Some(gid as u32);
                Ok(gid)
            }
            (
                TableBackend::SingleUtf8 { bytes, offsets, null_group, slots, mask },
                TableBackend::SingleUtf8 { bytes: s_bytes, offsets: s_offsets, null_group: s_null, .. },
            ) => {
                if *s_null == Some(src_gid as u32) {
                    if let Some(gid) = *null_group {
                        return Ok(gid as usize);
                    }
                    let gid = offsets.len() - 1;
                    if gid >= i32::MAX as usize {
                        return Err(invalid(
                            crate::errors::GROUP_COUNT,
                            "Aggregate group count exceeds the reference vector limit",
                        ));
                    }
                    offsets.push(bytes.len() as i32);
                    *null_group = Some(gid as u32);
                    return Ok(gid);
                }
                let s_start = s_offsets[src_gid] as usize;
                let s_end = s_offsets[src_gid + 1] as usize;
                let s = &s_bytes[s_start..s_end];
                let h = hash_bytes(s);
                let h32 = (h ^ (h >> 32)) as u32;
                let mut idx = (h as usize) & *mask;
                loop {
                    let (sh, sgid) = slots[idx];
                    if sgid == EMPTY_SLOT {
                        break;
                    }
                    if sh == h32 {
                        let g = sgid as usize;
                        let start = offsets[g] as usize;
                        let end = offsets[g + 1] as usize;
                        if &bytes[start..end] == s {
                            return Ok(g);
                        }
                    }
                    idx = (idx + 1) & *mask;
                }
                let gid = offsets.len() - 1;
                if gid >= i32::MAX as usize {
                    return Err(invalid(
                        crate::errors::GROUP_COUNT,
                        "Aggregate group count exceeds the reference vector limit",
                    ));
                }
                let next_end = bytes.len().checked_add(s.len()).ok_or_else(agg_size_error)?;
                if next_end > i32::MAX as usize {
                    return Err(agg_size_error());
                }
                bytes.extend_from_slice(s);
                offsets.push(next_end as i32);
                slots[idx] = (h32, gid as u32);
                if (offsets.len() - 1) * 10 >= slots.len() * 7 {
                    rehash_utf8(bytes, offsets, *null_group, slots, mask, &self.memory)?;
                }
                Ok(gid)
            }
            (
                TableBackend::Multi { cols, slots, mask, len },
                TableBackend::Multi { cols: s_cols, .. },
            ) => {
                let mut h = 0u64;
                for col in s_cols {
                    h = combine_hash(h, col.hash_at(src_gid));
                }
                let h32 = (h ^ (h >> 32)) as u32;
                let mut idx = (h as usize) & *mask;
                loop {
                    let (sh, sgid) = slots[idx];
                    if sgid == EMPTY_SLOT {
                        break;
                    }
                    if sh == h32 {
                        let g = sgid as usize;
                        if cols.iter().zip(s_cols).all(|(d, s)| d.matches_storage(g, s, src_gid)) {
                            return Ok(g);
                        }
                    }
                    idx = (idx + 1) & *mask;
                }
                let gid = *len;
                if gid >= i32::MAX as usize {
                    return Err(invalid(
                        crate::errors::GROUP_COUNT,
                        "Aggregate group count exceeds the reference vector limit",
                    ));
                }
                for (d, s) in cols.iter_mut().zip(s_cols) {
                    d.push_from_storage(s, src_gid)?;
                }
                *len += 1;
                slots[idx] = (h32, gid as u32);
                if *len * 10 >= slots.len() * 7 {
                    rehash_multi(cols, *len, slots, mask, &self.memory)?;
                }
                Ok(gid)
            }
            _ => unreachable!(),
        }
    }

    fn backend_bytes(backend: &TableBackend) -> usize {
        match backend {
            TableBackend::SingleI64 { keys, slots, .. } => keys
                .capacity()
                .saturating_mul(size_of::<i64>())
                .saturating_add(slots.capacity().saturating_mul(size_of::<u32>()))
                .saturating_add(256),
            TableBackend::SingleBool { .. } => 256,
            TableBackend::SingleUtf8 { bytes, offsets, slots, .. } => bytes
                .capacity()
                .saturating_add(offsets.capacity().saturating_mul(size_of::<i32>()))
                .saturating_add(slots.capacity().saturating_mul(size_of::<(u32, u32)>()))
                .saturating_add(256),
            TableBackend::Multi { cols, slots, .. } => {
                let col_bytes: usize = cols.iter().map(KeyColStorage::retained_bytes).sum();
                col_bytes
                    .saturating_add(slots.capacity().saturating_mul(size_of::<(u32, u32)>()))
                    .saturating_add(256)
            }
        }
    }

    fn sync_reservation(&mut self) -> Result<()> {
        let bytes = Self::backend_bytes(&self.backend);
        let lease = Arc::get_mut(&mut self.reservation).expect("group table owns its reservation");
        if bytes > lease.bytes() {
            lease.grow_to(bytes)?;
        }
        Ok(())
    }

    /// Maps every row of `batch` to a `group_id` via `admit(row, ordinal, is_new) -> Result<bool>`.
    /// Returns `Ok(true)` if the batch's key columns matched the primitive layout,
    /// or `Ok(false)` if this batch requires falling back to `BatchKeyIndex`.
    pub(crate) fn try_admit_batch(
        &mut self,
        batch: &ColumnBatch,
        group_positions: &[usize],
        work: &impl BatchWork,
        mut admit: impl FnMut(usize, usize, bool) -> Result<bool>,
    ) -> Result<bool> {
        debug_assert_eq!(group_positions.len(), self.specs.len());
        let mut bound = Vec::with_capacity(self.specs.len());
        for (&pos, spec) in group_positions.iter().zip(&self.specs) {
            let Some(col) = batch.columns.get(pos).and_then(|c| BatchKeyCol::bind(c, batch.len, spec)) else {
                return Ok(false);
            };
            bound.push(col);
        }

        match &mut self.backend {
            TableBackend::SingleI64 { keys, null_group, slots, mask, .. } => {
                match bound[0] {
                    BatchKeyCol::AllNull => {
                        for row in 0..batch.len {
                            work.check_cancelled_at(row)?;
                            if let Some(gid) = *null_group {
                                admit(row, gid as usize, false)?;
                            } else {
                                let gid = keys.len();
                                if admit(row, gid, true)? {
                                    keys.push(0);
                                    *null_group = Some(gid as u32);
                                }
                            }
                        }
                    }
                    BatchKeyCol::I64(vals, nulls) => {
                        for (row, &val) in vals.iter().enumerate() {
                            work.check_cancelled_at(row)?;
                            if nulls.is_some_and(|n| !n.is_valid(row)) {
                                if let Some(gid) = *null_group {
                                    admit(row, gid as usize, false)?;
                                } else {
                                    let gid = keys.len();
                                    if admit(row, gid, true)? {
                                        keys.push(0);
                                        *null_group = Some(gid as u32);
                                    }
                                }
                                continue;
                            }
                            let h = hash_i64(val) as usize;
                            let mut idx = h & *mask;
                            let mut found = None;
                            loop {
                                let slot = slots[idx];
                                if slot == EMPTY_SLOT {
                                    break;
                                }
                                if keys[slot as usize] == val {
                                    found = Some(slot as usize);
                                    break;
                                }
                                idx = (idx + 1) & *mask;
                            }
                            if let Some(gid) = found {
                                admit(row, gid, false)?;
                            } else {
                                let gid = keys.len();
                                if admit(row, gid, true)? {
                                    if gid >= i32::MAX as usize {
                                        return Err(invalid(
                                            crate::errors::GROUP_COUNT,
                                            "Aggregate group count exceeds the reference vector limit",
                                        ));
                                    }
                                    keys.push(val);
                                    slots[idx] = gid as u32;
                                    if keys.len() * 10 >= slots.len() * 7 {
                                        rehash_i64(keys, *null_group, slots, mask, &self.memory)?;
                                    }
                                }
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
            TableBackend::SingleBool { slots, order } => match bound[0] {
                BatchKeyCol::AllNull => {
                    for row in 0..batch.len {
                        work.check_cancelled_at(row)?;
                        if let Some(gid) = slots[2] {
                            admit(row, gid as usize, false)?;
                        } else {
                            let gid = order.len();
                            if admit(row, gid, true)? {
                                order.push(2);
                                slots[2] = Some(gid as u32);
                            }
                        }
                    }
                }
                BatchKeyCol::Bool(arr) => {
                    let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                    for row in 0..batch.len {
                        work.check_cancelled_at(row)?;
                        let bucket = if nulls.is_some_and(|n| !n.is_valid(row)) {
                            2usize
                        } else {
                            usize::from(arr.value(row))
                        };
                        if let Some(gid) = slots[bucket] {
                            admit(row, gid as usize, false)?;
                        } else {
                            let gid = order.len();
                            if admit(row, gid, true)? {
                                order.push(bucket as u8);
                                slots[bucket] = Some(gid as u32);
                            }
                        }
                    }
                }
                _ => unreachable!(),
            },
            TableBackend::SingleUtf8 { bytes, offsets, null_group, slots, mask } => match bound[0] {
                BatchKeyCol::AllNull => {
                    for row in 0..batch.len {
                        work.check_cancelled_at(row)?;
                        if let Some(gid) = *null_group {
                            admit(row, gid as usize, false)?;
                        } else {
                            let gid = offsets.len() - 1;
                            if admit(row, gid, true)? {
                                offsets.push(bytes.len() as i32);
                                *null_group = Some(gid as u32);
                            }
                        }
                    }
                }
                BatchKeyCol::Utf8(arr) => {
                    let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                    for row in 0..batch.len {
                        work.check_cancelled_at(row)?;
                        if nulls.is_some_and(|n| !n.is_valid(row)) {
                            if let Some(gid) = *null_group {
                                admit(row, gid as usize, false)?;
                            } else {
                                let gid = offsets.len() - 1;
                                if admit(row, gid, true)? {
                                    offsets.push(bytes.len() as i32);
                                    *null_group = Some(gid as u32);
                                }
                            }
                            continue;
                        }
                        let s = arr.value(row).as_bytes();
                        let h = hash_bytes(s);
                        let h32 = (h ^ (h >> 32)) as u32;
                        let mut idx = (h as usize) & *mask;
                        let mut found = None;
                        loop {
                            let (sh, sgid) = slots[idx];
                            if sgid == EMPTY_SLOT {
                                break;
                            }
                            if sh == h32 {
                                let g = sgid as usize;
                                let start = offsets[g] as usize;
                                let end = offsets[g + 1] as usize;
                                if &bytes[start..end] == s {
                                    found = Some(g);
                                    break;
                                }
                            }
                            idx = (idx + 1) & *mask;
                        }
                        if let Some(gid) = found {
                            admit(row, gid, false)?;
                        } else {
                            let gid = offsets.len() - 1;
                            if admit(row, gid, true)? {
                                if gid >= i32::MAX as usize {
                                    return Err(invalid(
                                        crate::errors::GROUP_COUNT,
                                        "Aggregate group count exceeds the reference vector limit",
                                    ));
                                }
                                let next_end = bytes.len().checked_add(s.len()).ok_or_else(agg_size_error)?;
                                if next_end > i32::MAX as usize {
                                    return Err(agg_size_error());
                                }
                                bytes.extend_from_slice(s);
                                offsets.push(next_end as i32);
                                slots[idx] = (h32, gid as u32);
                                if (offsets.len() - 1) * 10 >= slots.len() * 7 {
                                    rehash_utf8(bytes, offsets, *null_group, slots, mask, &self.memory)?;
                                }
                            }
                        }
                    }
                }
                _ => unreachable!(),
            },
            TableBackend::Multi { cols, slots, mask, len } => {
                for row in 0..batch.len {
                    work.check_cancelled_at(row)?;
                    let mut h = 0u64;
                    for col in &bound {
                        let ch = match col {
                            BatchKeyCol::AllNull => 0x9e37_79b9_7f4a_7c15u64,
                            BatchKeyCol::I64(vals, nulls) => {
                                if nulls.is_some_and(|n| !n.is_valid(row)) {
                                    0x9e37_79b9_7f4a_7c15u64
                                } else {
                                    hash_i64(vals[row])
                                }
                            }
                            BatchKeyCol::Bool(arr) => {
                                if arr.is_null(row) {
                                    0x9e37_79b9_7f4a_7c15u64
                                } else if arr.value(row) {
                                    0x243f_6a88_85a3_08d3u64
                                } else {
                                    0x1319_8a2e_0370_7344u64
                                }
                            }
                            BatchKeyCol::Utf8(arr) => {
                                if arr.is_null(row) {
                                    0x9e37_79b9_7f4a_7c15u64
                                } else {
                                    hash_bytes(arr.value(row).as_bytes())
                                }
                            }
                        };
                        h = combine_hash(h, ch);
                    }
                    let h32 = (h ^ (h >> 32)) as u32;
                    let mut idx = (h as usize) & *mask;
                    let mut found = None;
                    loop {
                        let (sh, sgid) = slots[idx];
                        if sgid == EMPTY_SLOT {
                            break;
                        }
                        if sh == h32 {
                            let g = sgid as usize;
                            if cols.iter().zip(&bound).all(|(storage, col)| storage.matches(g, col, row)) {
                                found = Some(g);
                                break;
                            }
                        }
                        idx = (idx + 1) & *mask;
                    }
                    if let Some(gid) = found {
                        admit(row, gid, false)?;
                    } else {
                        let gid = *len;
                        if admit(row, gid, true)? {
                            if gid >= i32::MAX as usize {
                                return Err(invalid(
                                    crate::errors::GROUP_COUNT,
                                    "Aggregate group count exceeds the reference vector limit",
                                ));
                            }
                            for (storage, col) in cols.iter_mut().zip(&bound) {
                                storage.push(col, row)?;
                            }
                            *len += 1;
                            slots[idx] = (h32, gid as u32);
                            if *len * 10 >= slots.len() * 7 {
                                rehash_multi(cols, *len, slots, mask, &self.memory)?;
                            }
                        }
                    }
                }
            }
        }
        self.sync_reservation()?;
        Ok(true)
    }

    /// Consumes this group table and emits the unique group key columns as a
    /// `ColumnBatch` in exact first-seen `0..len` order.
    pub(crate) fn into_group_keys(
        self,
        key_schema: &rtdb_plan::Schema,
    ) -> Result<Option<ColumnBatch>> {
        let len = self.len();
        if len == 0 {
            return Ok(None);
        }
        let fields = key_schema.fields();
        let columns = match self.backend {
            TableBackend::SingleI64 { spec, keys, null_group, .. } => {
                let has_nulls = null_group.is_some();
                let logical = if has_nulls {
                    fields[0].data_type.clone().maybe()
                } else {
                    spec.logical_type(false)
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&fields[0].name, &logical)?);
                let nulls = null_group.map(|ng| {
                    let ng = ng as usize;
                    NullBuffer::from_iter((0..len).map(|i| i != ng))
                });
                let array: ArrayRef = match spec {
                    GroupKeySpec::I64 => Arc::new(Int64Array::new(ScalarBuffer::from(keys), nulls)),
                    GroupKeySpec::Timestamp { unit, timezone } => {
                        let tz: Arc<str> = Arc::from(timezone);
                        match unit {
                            TimeUnit::Second => Arc::new(
                                TimestampSecondArray::new(ScalarBuffer::from(keys), nulls).with_timezone(tz),
                            ),
                            TimeUnit::Millisecond => Arc::new(
                                TimestampMillisecondArray::new(ScalarBuffer::from(keys), nulls).with_timezone(tz),
                            ),
                            TimeUnit::Microsecond => Arc::new(
                                TimestampMicrosecondArray::new(ScalarBuffer::from(keys), nulls).with_timezone(tz),
                            ),
                            TimeUnit::Nanosecond => Arc::new(
                                TimestampNanosecondArray::new(ScalarBuffer::from(keys), nulls).with_timezone(tz),
                            ),
                        }
                    }
                    _ => unreachable!(),
                };
                vec![Column::Arrow { array, field: arrow_field, logical: Some(logical) }]
            }
            TableBackend::SingleBool { slots, order } => {
                let has_nulls = slots[2].is_some();
                let logical = if has_nulls {
                    fields[0].data_type.clone().maybe()
                } else {
                    LogicalType::Scalar(ScalarType::Bool)
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&fields[0].name, &logical)?);
                let mut bits = BooleanBufferBuilder::new(len);
                for &b in &order {
                    bits.append(b == 1);
                }
                let nulls = has_nulls.then(|| NullBuffer::from_iter(order.iter().map(|&b| b != 2)));
                let array: ArrayRef = Arc::new(BooleanArray::new(bits.finish(), nulls));
                vec![Column::Arrow { array, field: arrow_field, logical: Some(logical) }]
            }
            TableBackend::SingleUtf8 { bytes, offsets, null_group, .. } => {
                let has_nulls = null_group.is_some();
                let logical = if has_nulls {
                    fields[0].data_type.clone().maybe()
                } else {
                    LogicalType::Scalar(ScalarType::Utf8)
                };
                let arrow_field = Arc::new(rtdb_columnar::to_field(&fields[0].name, &logical)?);
                let nulls = null_group.map(|ng| {
                    let ng = ng as usize;
                    NullBuffer::from_iter((0..len).map(|i| i != ng))
                });
                let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
                let array: ArrayRef = Arc::new(StringArray::new(offsets, Buffer::from_vec(bytes), nulls));
                vec![Column::Arrow { array, field: arrow_field, logical: Some(logical) }]
            }
            TableBackend::Multi { cols, .. } => cols
                .into_iter()
                .zip(fields.iter())
                .map(|(col, field)| col.into_column(&field.name, &field.data_type))
                .collect::<Result<Vec<_>>>()?,
        };

        let mut total_bytes = columns.len().saturating_mul(size_of::<Column>()).saturating_add(256);
        for col in &columns {
            total_bytes = total_bytes.saturating_add(col.retained_bytes()?);
        }
        let charge = self.memory.reserve(total_bytes)?;
        drop(self.reservation);
        ColumnBatch::settled(columns, len, charge).map(Some)
    }
}

fn rehash_i64(
    keys: &[i64],
    null_group: Option<u32>,
    slots: &mut Vec<u32>,
    mask: &mut usize,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let new_cap = slots.len().checked_mul(2).ok_or_else(agg_size_error)?;
    let _tmp = memory.reserve(new_cap.checked_mul(size_of::<u32>()).ok_or_else(agg_size_error)?)?;
    let mut new_slots = vec![EMPTY_SLOT; new_cap];
    let new_mask = new_cap - 1;
    for (gid, &val) in keys.iter().enumerate() {
        if null_group == Some(gid as u32) {
            continue;
        }
        let mut idx = (hash_i64(val) as usize) & new_mask;
        while new_slots[idx] != EMPTY_SLOT {
            idx = (idx + 1) & new_mask;
        }
        new_slots[idx] = gid as u32;
    }
    *slots = new_slots;
    *mask = new_mask;
    Ok(())
}

fn rehash_utf8(
    bytes: &[u8],
    offsets: &[i32],
    null_group: Option<u32>,
    slots: &mut Vec<(u32, u32)>,
    mask: &mut usize,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let new_cap = slots.len().checked_mul(2).ok_or_else(agg_size_error)?;
    let _tmp = memory.reserve(new_cap.checked_mul(size_of::<(u32, u32)>()).ok_or_else(agg_size_error)?)?;
    let mut new_slots = vec![(0, EMPTY_SLOT); new_cap];
    let new_mask = new_cap - 1;
    let count = offsets.len() - 1;
    for gid in 0..count {
        if null_group == Some(gid as u32) {
            continue;
        }
        let start = offsets[gid] as usize;
        let end = offsets[gid + 1] as usize;
        let h = hash_bytes(&bytes[start..end]);
        let h32 = (h ^ (h >> 32)) as u32;
        let mut idx = (h as usize) & new_mask;
        while new_slots[idx].1 != EMPTY_SLOT {
            idx = (idx + 1) & new_mask;
        }
        new_slots[idx] = (h32, gid as u32);
    }
    *slots = new_slots;
    *mask = new_mask;
    Ok(())
}

fn rehash_multi(
    cols: &[KeyColStorage],
    len: usize,
    slots: &mut Vec<(u32, u32)>,
    mask: &mut usize,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let new_cap = slots.len().checked_mul(2).ok_or_else(agg_size_error)?;
    let _tmp = memory.reserve(new_cap.checked_mul(size_of::<(u32, u32)>()).ok_or_else(agg_size_error)?)?;
    let mut new_slots = vec![(0, EMPTY_SLOT); new_cap];
    let new_mask = new_cap - 1;
    for gid in 0..len {
        let mut h = 0u64;
        for col in cols {
            let ch = match col {
                KeyColStorage::I64 { values, valid, .. } => {
                    if valid[gid] == 0 {
                        0x9e37_79b9_7f4a_7c15u64
                    } else {
                        hash_i64(values[gid])
                    }
                }
                KeyColStorage::Bool { values, .. } => match values[gid] {
                    0 => 0x1319_8a2e_0370_7344u64,
                    1 => 0x243f_6a88_85a3_08d3u64,
                    _ => 0x9e37_79b9_7f4a_7c15u64,
                },
                KeyColStorage::Utf8 { bytes, offsets, valid, .. } => {
                    if valid[gid] == 0 {
                        0x9e37_79b9_7f4a_7c15u64
                    } else {
                        let start = offsets[gid] as usize;
                        let end = offsets[gid + 1] as usize;
                        hash_bytes(&bytes[start..end])
                    }
                }
            };
            h = combine_hash(h, ch);
        }
        let h32 = (h ^ (h >> 32)) as u32;
        let mut idx = (h as usize) & new_mask;
        while new_slots[idx].1 != EMPTY_SLOT {
            idx = (idx + 1) & new_mask;
        }
        new_slots[idx] = (h32, gid as u32);
    }
    *slots = new_slots;
    *mask = new_mask;
    Ok(())
}

// ============================================================================
// Part 4: Morsel-Driven Parallel Global & Two-Phase GROUP BY Orchestration
// ============================================================================

/// Target accumulator slice exposed to the parallel morsel aggregation drivers.
pub(crate) enum ParallelAggTarget<'a> {
    Counts {
        counts: &'a mut GroupStates<i64>,
        all: bool,
        argument: Option<usize>,
        filter: Option<&'a rtdb_eval::Program>,
    },
    Vectorized {
        acc: &'a mut VectorizedAccumulator,
        argument: Option<usize>,
        filter: Option<&'a rtdb_eval::Program>,
    },
}

enum WorkerAggState {
    Counts {
        values: Vec<i64>,
        reservation: Arc<MemoryReservation>,
    },
    Vectorized {
        acc: VectorizedAccumulator,
        f64_best_rows: Option<Vec<usize>>,
    },
}

impl WorkerAggState {
    fn ensure(&mut self, count: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Counts { values, reservation } => {
                if values.len() < count {
                    let bytes = count.checked_mul(size_of::<i64>()).ok_or_else(agg_size_error)?;
                    let lease = Arc::get_mut(reservation).expect("worker counts owns reservation");
                    if bytes > lease.bytes() {
                        lease.grow_to(bytes)?;
                    }
                    values.resize(count, 0);
                }
            }
            Self::Vectorized { acc, f64_best_rows } => {
                acc.ensure(count)?;
                if let Some(rows) = f64_best_rows && rows.len() < count {
                    rows.resize(count, usize::MAX);
                }
            }
        }
        let _ = memory;
        Ok(())
    }
}

enum TargetSpec<'a> {
    Counts { all: bool, argument: Option<usize>, filter: Option<&'a rtdb_eval::Program> },
    Vectorized { template: &'a VectorizedAccumulator, argument: Option<usize>, filter: Option<&'a rtdb_eval::Program> },
}

fn build_target_specs<'a>(
    batch: &ColumnBatch,
    targets: &'a [ParallelAggTarget<'_>],
) -> Option<Vec<TargetSpec<'a>>> {
    let mut specs = Vec::with_capacity(targets.len());
    for target in targets {
        match target {
            ParallelAggTarget::Counts { all, argument, filter, .. } => {
                if !can_accumulate_counts(batch, *all, *argument) {
                    return None;
                }
                specs.push(TargetSpec::Counts { all: *all, argument: *argument, filter: *filter });
            }
            ParallelAggTarget::Vectorized { acc, argument, filter } => {
                if !acc.can_accumulate(batch, *argument) {
                    return None;
                }
                specs.push(TargetSpec::Vectorized { template: acc, argument: *argument, filter: *filter });
            }
        }
    }
    Some(specs)
}

fn init_worker_aggs(
    specs: &[TargetSpec<'_>],
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<WorkerAggState>> {
    let mut aggs = Vec::with_capacity(specs.len());
    for spec in specs {
        match spec {
            TargetSpec::Counts { .. } => {
                aggs.push(WorkerAggState::Counts {
                    values: Vec::new(),
                    reservation: memory.reserve(0)?,
                });
            }
            TargetSpec::Vectorized { template, .. } => {
                let acc = template.new_empty_like()?;
                let f64_best_rows = acc.is_f64_extremum().then(Vec::new);
                aggs.push(WorkerAggState::Vectorized { acc, f64_best_rows });
            }
        }
    }
    Ok(aggs)
}

/// Parallel morsel-driven global (ungrouped) aggregation across all vectorized
/// targets in one scoped pass. Returns `Ok(true)` if handled in parallel, or
/// `Ok(false)` to use the serial path.
pub(crate) fn try_accumulate_global_parallel<W: AggregateWork>(
    batch: &ColumnBatch,
    targets: &mut [ParallelAggTarget<'_>],
    execution: &W,
    config: MorselConfig,
) -> Result<bool> {
    if targets.is_empty() || !config.should_parallelize(batch.len) {
        return Ok(false);
    }
    if !batch.columns.iter().all(|c| matches!(c, Column::Arrow { .. })) {
        return Ok(false);
    }
    let Some(specs) = build_target_specs(batch, targets) else {
        return Ok(false);
    };

    let memory = execution.memory();
    let ranges = config.balanced_morsel_ranges(batch.len, 2, 1);

    let outcome = run_morsel_workers(
        config,
        &ranges,
        || execution.check_cancelled(),
        |_| -> Result<MorselOutcome<Vec<WorkerAggState>>> {
            let mut aggs = init_worker_aggs(&specs, memory)?;
            for agg in &mut aggs {
                agg.ensure(1, memory)?;
            }
            Ok(MorselOutcome::Done(aggs))
        },
        |worker_aggs, _, range, aborted| -> Result<MorselOutcome<()>> {
            let work = ScopedMorselWork::new(execution, aborted);
            let Some(view) = slice_arrow_batch_readonly(batch, range.clone(), memory)? else {
                return Ok(MorselOutcome::Fallback);
            };
            let mapping = GroupMapping::Global(view.len);
            for (agg, spec) in worker_aggs.iter_mut().zip(&specs) {
                match (agg, spec) {
                    (
                        WorkerAggState::Counts { values, .. },
                        TargetSpec::Counts { all, argument, filter },
                    ) => {
                        let sel = filter.map(|f| execution.filter_selection(&view, f)).transpose()?;
                        if !try_accumulate_counts(values, &view, mapping, *all, *argument, sel.as_ref(), &work)? {
                            return Ok(MorselOutcome::Fallback);
                        }
                    }
                    (
                        WorkerAggState::Vectorized { acc, f64_best_rows },
                        TargetSpec::Vectorized { argument, filter, .. },
                    ) => {
                        let sel = filter.map(|f| execution.filter_selection(&view, f)).transpose()?;
                        let ok = if let Some(best_rows) = f64_best_rows.as_mut() {
                            acc.try_accumulate_f64_tracked(
                                &view,
                                *argument,
                                mapping,
                                sel.as_ref(),
                                1,
                                range.start,
                                best_rows,
                                &work,
                            )?
                        } else {
                            acc.try_accumulate(&view, *argument, mapping, sel.as_ref(), 1, &work)?
                        };
                        if !ok {
                            return Ok(MorselOutcome::Fallback);
                        }
                    }
                    _ => unreachable!(),
                }
            }
            Ok(MorselOutcome::Done(()))
        },
    )?;

    let MorselOutcome::Done(worker_states) = outcome else {
        return Ok(false);
    };

    // Phase 2: Deterministic merge into the global target accumulators.
    // Track per-target best row for F64 extremum NaN tie-breaking (earlier batches
    // already win via `0` sentinel if already valid).
    let mut dst_f64_rows: Vec<Option<[usize; 1]>> = targets
        .iter()
        .map(|t| match t {
            ParallelAggTarget::Vectorized { acc, .. } if acc.is_f64_extremum() => {
                let already_valid = match &acc.storage {
                    AccStorage::F64 { valid, .. } => valid.first().copied().unwrap_or(0) != 0,
                    _ => false,
                };
                Some([if already_valid { 0 } else { usize::MAX }])
            }
            _ => None,
        })
        .collect();

    for target in targets.iter_mut() {
        match target {
            ParallelAggTarget::Counts { counts, .. } => counts.ensure(1)?,
            ParallelAggTarget::Vectorized { acc, .. } => acc.ensure(1)?,
        }
    }

    for worker_aggs in worker_states {
        for ((target, agg), dst_tie) in targets
            .iter_mut()
            .zip(worker_aggs)
            .zip(dst_f64_rows.iter_mut())
        {
            match (target, agg) {
                (
                    ParallelAggTarget::Counts { counts, .. },
                    WorkerAggState::Counts { values, reservation },
                ) => {
                    counts.values[0] = counts.values[0].wrapping_add(values[0]);
                    drop(reservation);
                }
                (
                    ParallelAggTarget::Vectorized { acc, .. },
                    WorkerAggState::Vectorized { acc: src, f64_best_rows },
                ) => {
                    let tie = match (dst_tie.as_mut(), f64_best_rows.as_deref()) {
                        (Some(dr), Some(sr)) => Some((dr.as_mut_slice(), sr)),
                        _ => None,
                    };
                    acc.merge_from(src, None, 1, tie)?;
                }
                _ => unreachable!(),
            }
        }
    }
    Ok(true)
}

struct WorkerGroupState {
    table: VectorizedGroupTable,
    first_row: Vec<usize>,
    first_row_res: Arc<MemoryReservation>,
    aggs: Vec<WorkerAggState>,
    mapping: Vec<i32>,
    _mapping_res: Arc<MemoryReservation>,
}

/// Parallel two-phase morsel-driven `GROUP BY` + vectorized aggregation.
///
/// Phase 1: Scoped workers steal morsels via `AtomicUsize` in strictly increasing
/// global row order, building thread-local `VectorizedGroupTable` + partial
/// accumulators while recording each local group's global `first_row`.
/// Phase 2: Deterministic P-way merge picks the minimum `first_row` head across
/// workers so global group assignment preserves **100% exact first-seen order**,
/// then merges all partial accumulators into `targets`.
///
/// Respects `spill_allowance`: if memory/spill headroom is insufficient, aborts
/// cleanly with zero partial mutation and returns `Ok(false)` so the caller runs
/// the exact serial `GroupSpill` path.
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_accumulate_grouped_parallel<W: AggregateWork>(
    batch: &ColumnBatch,
    group_positions: &[usize],
    global_table: &mut VectorizedGroupTable,
    targets: &mut [ParallelAggTarget<'_>],
    spill_allowance: Option<usize>,
    execution: &W,
    config: MorselConfig,
) -> Result<bool> {
    if !config.should_parallelize(batch.len) {
        return Ok(false);
    }
    if spill_allowance == Some(0) {
        return Ok(false);
    }
    if !batch.columns.iter().all(|c| matches!(c, Column::Arrow { .. })) {
        return Ok(false);
    }
    if !global_table.can_bind_batch(batch, group_positions) {
        return Ok(false);
    }
    let Some(specs) = build_target_specs(batch, targets) else {
        return Ok(false);
    };

    let memory = execution.memory();
    let ranges = config.balanced_morsel_ranges(batch.len, 2, 1);
    let morsel_cap = ranges.iter().map(|r| r.len()).max().unwrap_or(1);
    let num_aggs = targets.len();
    let per_worker_spill_cap = spill_allowance.map(|a| a / 2);

    let outcome = run_morsel_workers(
        config,
        &ranges,
        || execution.check_cancelled(),
        |_| -> Result<MorselOutcome<WorkerGroupState>> {
            let Some(table) = global_table.new_empty_like()? else {
                return Ok(MorselOutcome::Fallback);
            };
            let Some(mapping_res) = memory.try_reserve(morsel_cap.saturating_mul(size_of::<i32>())) else {
                return Ok(MorselOutcome::Fallback);
            };
            let first_row_res = match memory.try_reserve(0) {
                Some(r) => r,
                None => return Ok(MorselOutcome::Fallback),
            };
            let aggs = match init_worker_aggs(&specs, memory) {
                Ok(a) => a,
                Err(e) if is_resource_exhausted(&e) => return Ok(MorselOutcome::Fallback),
                Err(e) => return Err(e),
            };
            Ok(MorselOutcome::Done(WorkerGroupState {
                table,
                first_row: Vec::new(),
                first_row_res,
                aggs,
                mapping: Vec::with_capacity(morsel_cap),
                _mapping_res: mapping_res,
            }))
        },
        |state, _, range, aborted| -> Result<MorselOutcome<()>> {
            let work = ScopedMorselWork::new(execution, aborted);
            let view = match slice_arrow_batch_readonly(batch, range.clone(), memory) {
                Ok(Some(v)) => v,
                Ok(None) => return Ok(MorselOutcome::Fallback),
                Err(e) if is_resource_exhausted(&e) && spill_allowance.is_some() => {
                    return Ok(MorselOutcome::Fallback);
                }
                Err(e) => return Err(e),
            };
            state.mapping.clear();
            let row_offset = range.start;
            let admit_res = state.table.try_admit_batch(&view, group_positions, &work, |row, lgid, is_new| {
                if is_new {
                    state.first_row.push(row_offset + row);
                }
                state.mapping.push(lgid as i32);
                Ok(true)
            });
            match admit_res {
                Ok(true) => {}
                Ok(false) => return Ok(MorselOutcome::Fallback),
                Err(e) if is_resource_exhausted(&e) && spill_allowance.is_some() => {
                    return Ok(MorselOutcome::Fallback);
                }
                Err(e) => return Err(e),
            }
            let first_row_bytes = state.first_row.capacity().saturating_mul(size_of::<usize>());
            let lease = Arc::get_mut(&mut state.first_row_res).expect("worker owns first_row_res");
            if first_row_bytes > lease.bytes() {
                if let Err(e) = lease.grow_to(first_row_bytes) {
                    if is_resource_exhausted(&e) && spill_allowance.is_some() {
                        return Ok(MorselOutcome::Fallback);
                    }
                    return Err(e);
                }
            }
            if let Some(cap) = per_worker_spill_cap
                && state.table.retained_bytes() > cap
            {
                return Ok(MorselOutcome::Fallback);
            }
            let local_groups = state.table.len();
            let mapping = GroupMapping::Grouped(&state.mapping);
            for (agg, spec) in state.aggs.iter_mut().zip(&specs) {
                if let Err(e) = agg.ensure(local_groups, memory) {
                    if is_resource_exhausted(&e) && spill_allowance.is_some() {
                        return Ok(MorselOutcome::Fallback);
                    }
                    return Err(e);
                }
                match (agg, spec) {
                    (
                        WorkerAggState::Counts { values, .. },
                        TargetSpec::Counts { all, argument, filter },
                    ) => {
                        let sel = filter.map(|f| execution.filter_selection(&view, f)).transpose()?;
                        if !try_accumulate_counts(values, &view, mapping, *all, *argument, sel.as_ref(), &work)? {
                            return Ok(MorselOutcome::Fallback);
                        }
                    }
                    (
                        WorkerAggState::Vectorized { acc, f64_best_rows },
                        TargetSpec::Vectorized { argument, filter, .. },
                    ) => {
                        let sel = filter.map(|f| execution.filter_selection(&view, f)).transpose()?;
                        let res = if let Some(best_rows) = f64_best_rows.as_mut() {
                            acc.try_accumulate_f64_tracked(
                                &view,
                                *argument,
                                mapping,
                                sel.as_ref(),
                                local_groups,
                                row_offset,
                                best_rows,
                                &work,
                            )
                        } else {
                            acc.try_accumulate(&view, *argument, mapping, sel.as_ref(), local_groups, &work)
                        };
                        match res {
                            Ok(true) => {}
                            Ok(false) => return Ok(MorselOutcome::Fallback),
                            Err(e) if is_resource_exhausted(&e) && spill_allowance.is_some() => {
                                return Ok(MorselOutcome::Fallback);
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    _ => unreachable!(),
                }
            }
            Ok(MorselOutcome::Done(()))
        },
    )?;

    let MorselOutcome::Done(workers) = outcome else {
        return Ok(false);
    };
    if workers.is_empty() {
        return Ok(true);
    }

    // Check GroupSpill allowance conservatively before committing any new group to `global_table`.
    let total_local_groups: usize = workers.iter().map(|w| w.table.len()).sum();
    if let Some(allow) = spill_allowance {
        let est_per_group = 192usize.saturating_add(64usize.saturating_mul(num_aggs))
            .saturating_add(group_positions.len().saturating_mul(32));
        let est_new = total_local_groups.saturating_mul(est_per_group);
        if est_new > allow {
            return Ok(false);
        }
    }

    // Phase 2: Deterministic P-way merge in exact global `first_row` order!
    // Each worker's `first_row` vector is strictly increasing because morsel
    // indices were claimed monotonically via `AtomicUsize::fetch_add`.
    let map_bytes = total_local_groups
        .checked_mul(size_of::<u32>())
        .and_then(|b| b.checked_add(workers.len().saturating_mul(size_of::<Vec<u32>>())))
        .ok_or_else(agg_size_error)?;
    let _map_res = memory.reserve(map_bytes)?;
    let mut id_maps: Vec<Vec<u32>> = workers
        .iter()
        .map(|w| Vec::with_capacity(w.table.len()))
        .collect();
    let mut cursors = vec![0usize; workers.len()];
    let mut merged_count = 0usize;
    loop {
        execution.check_cancelled_at(merged_count)?;
        let mut best_w = None;
        let mut best_row = usize::MAX;
        for (w, worker) in workers.iter().enumerate() {
            let c = cursors[w];
            if c < worker.first_row.len() {
                let r = worker.first_row[c];
                if r < best_row {
                    best_row = r;
                    best_w = Some(w);
                }
            }
        }
        let Some(w) = best_w else { break; };
        let lgid = cursors[w];
        cursors[w] = lgid + 1;
        let ggid = global_table.insert_from_table(&workers[w].table, lgid)?;
        id_maps[w].push(ggid as u32);
        merged_count += 1;
    }
    global_table.sync_reservation()?;

    let total_groups = global_table.len();
    // Prepare F64 extremum tie-break row trackers (groups valid from earlier batches win with 0).
    let mut dst_f64_rows: Vec<Option<Vec<usize>>> = targets
        .iter()
        .map(|t| match t {
            ParallelAggTarget::Vectorized { acc, .. } if acc.is_f64_extremum() => {
                let mut rows = vec![usize::MAX; total_groups];
                if let AccStorage::F64 { valid, .. } = &acc.storage {
                    for (g, &ok) in valid.iter().enumerate() {
                        if ok != 0 {
                            rows[g] = 0;
                        }
                    }
                }
                Some(rows)
            }
            _ => None,
        })
        .collect();

    for target in targets.iter_mut() {
        match target {
            ParallelAggTarget::Counts { counts, .. } => counts.ensure(total_groups)?,
            ParallelAggTarget::Vectorized { acc, .. } => acc.ensure(total_groups)?,
        }
    }

    for (worker, id_map) in workers.into_iter().zip(&id_maps) {
        for ((target, agg), dst_tie) in targets
            .iter_mut()
            .zip(worker.aggs)
            .zip(dst_f64_rows.iter_mut())
        {
            match (target, agg) {
                (
                    ParallelAggTarget::Counts { counts, .. },
                    WorkerAggState::Counts { values, reservation },
                ) => {
                    for (lgid, v) in values.into_iter().enumerate() {
                        let g = id_map[lgid] as usize;
                        counts.values[g] = counts.values[g].wrapping_add(v);
                    }
                    drop(reservation);
                }
                (
                    ParallelAggTarget::Vectorized { acc, .. },
                    WorkerAggState::Vectorized { acc: src, f64_best_rows },
                ) => {
                    let tie = match (dst_tie.as_mut(), f64_best_rows.as_deref()) {
                        (Some(dr), Some(sr)) => Some((dr.as_mut_slice(), sr)),
                        _ => None,
                    };
                    acc.merge_from(src, Some(id_map), total_groups, tie)?;
                }
                _ => unreachable!(),
            }
        }
    }

    Ok(true)
}

fn is_resource_exhausted(error: &Anomaly) -> bool {
    use rtdb_value::error::{BusyKind, Kind};
    error.is(&Kind::Busy(BusyKind::ResourceExhausted))
}
