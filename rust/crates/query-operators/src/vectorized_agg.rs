//! Vectorized columnar aggregations.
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
//! - Two-phase morsel-driven parallel global and grouped aggregation with
//!   deterministic P-way merge preserving exact first-seen group order.

use std::mem::size_of;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, NullArray, PrimitiveArray, StringArray};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::DataType;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{BatchWork, Column, ColumnBatch, PredicateSelection};
use rtdb_plan::{AggregateExpr, AggregateFunction, Field as PlanField};
use rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    exact_sum::{LinearSum, Total},
    extremum,
    lex_native,
    logical::{LogicalType, ScalarType},
    scalar_order,
    sum_total,
    truth::Order,
    value::Value,
};

use crate::aggregate::AggregateWork;
use crate::flat_keys::flat;
use crate::group_table::GroupTable;
use crate::grouped::{GroupMapping, GroupStates, ScalarGroups};
use crate::invalid;
use crate::morsel::{
    MorselConfig, MorselOutcome, ScopedMorselWork, run_morsel_workers, slice_arrow_batch_readonly,
};
use crate::reduction::{AggregateTypes, ScalarState, without_nullability};

pub(crate) fn agg_size_error() -> rtdb_value::error::Anomaly {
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

/// Which rows a count reads.
enum CountedRows<'a> {
    None,
    All,
    Present(&'a NullBuffer),
}

/// The rows that `COUNT(*)` or `COUNT(col)` reads of a batch, or `None` when the column has no flat layout.
fn counted_rows(batch: &ColumnBatch, all: bool, argument: Option<usize>) -> Option<CountedRows<'_>> {
    if all { return Some(CountedRows::All); }
    let (array, _) = flat(batch.columns.get(argument?)?, batch.len)?;
    if !is_flat_null_exact_type(array.data_type()) { return None; }
    if array.data_type() == &DataType::Null { return Some(CountedRows::None); }
    Some(present_nulls(array.nulls()).map_or(CountedRows::All, CountedRows::Present))
}

/// Whether `COUNT(*)` or `COUNT(col)` can run on the vectorized path.
pub(crate) fn can_accumulate_counts(batch: &ColumnBatch, all: bool, argument: Option<usize>) -> bool {
    counted_rows(batch, all, argument).is_some()
}

fn present_nulls(nulls: Option<&NullBuffer>) -> Option<&NullBuffer> { nulls.filter(|nulls| nulls.null_count() > 0) }

/// Gives `take` the row and the group of every row that the filter keeps and whose cell is present. Whether there is a
/// filter, a null or a grouping is asked once and not for each row.
#[inline]
#[allow(clippy::indexing_slicing, reason = "A grouped page has one group number for each row.")]
fn for_each_kept(
    len: usize,
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
    take: impl FnMut(usize, usize),
) -> Result<()> {
    match mapping {
        GroupMapping::Global(_) => for_each_of(len, nulls, |_| 0, filter, work, take),
        GroupMapping::Grouped(groups) => {
            let groups = &groups[..len];
            for_each_of(len, nulls, |row| groups[row] as usize, filter, work, take)
        }
    }
}

#[inline]
fn for_each_of(
    len: usize,
    nulls: Option<&NullBuffer>,
    group: impl Fn(usize) -> usize,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
    take: impl FnMut(usize, usize),
) -> Result<()> {
    match (filter, present_nulls(nulls)) {
        (None, None) => for_each_where(len, |_| true, group, work, take),
        (Some(filter), None) => for_each_where(len, |row| filter.contains(row), group, work, take),
        (None, Some(nulls)) => for_each_where(len, |row| nulls.is_valid(row), group, work, take),
        (Some(filter), Some(nulls)) =>
            for_each_where(len, |row| filter.contains(row) && nulls.is_valid(row), group, work, take),
    }
}

#[inline]
fn for_each_where(
    len: usize,
    kept: impl Fn(usize) -> bool,
    group: impl Fn(usize) -> usize,
    work: &impl BatchWork,
    mut take: impl FnMut(usize, usize),
) -> Result<()> {
    for row in 0..len {
        work.check_cancelled_at(row)?;
        if kept(row) { take(row, group(row)); }
    }
    Ok(())
}

/// Attempts to accumulate `COUNT(*)` or `COUNT(col)` directly over Arrow arrays
/// and bitmaps. Returns `Ok(true)` if handled, or `Ok(false)` to fall back.
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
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
    let col_nulls = match counted_rows(batch, all, argument) {
        None => return Ok(false),
        Some(CountedRows::None) => return Ok(true),
        Some(CountedRows::All) => None,
        Some(CountedRows::Present(nulls)) => Some(nulls),
    };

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
        GroupMapping::Grouped(_) => {
            for_each_kept(len, col_nulls, mapping, filter, work, |_, group| counts[group] = counts[group].wrapping_add(1))?;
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
    /// Refuses a finite sum that no double holds.
    SqlSumF64,
    AvgF64,
    MinI64,
    MaxI64,
    MinF64,
    MaxF64,
    MinUtf8,
    MaxUtf8,
}

impl VectorizedKind {
    fn of(function: &AggregateFunction, input: &LogicalType, output: &LogicalType) -> Option<Self> {
        use ScalarType as S;
        let (LogicalType::Scalar(input), LogicalType::Scalar(output)) = (input, output) else { return None };
        Some(match (function, input, output) {
            (AggregateFunction::Sum | AggregateFunction::SqlSum, S::I64, S::I64) => Self::SumI64,
            (AggregateFunction::Average, S::I64, S::F64) => Self::AvgI64,
            (AggregateFunction::Sum, S::F64, S::F64) => Self::SumF64,
            (AggregateFunction::SqlSum, S::F64, S::F64) => Self::SqlSumF64,
            (AggregateFunction::Average, S::F64, S::F64) => Self::AvgF64,
            (AggregateFunction::Min, S::I64, S::I64) => Self::MinI64,
            (AggregateFunction::Max, S::I64, S::I64) => Self::MaxI64,
            (AggregateFunction::Min, S::F64, S::F64) => Self::MinF64,
            (AggregateFunction::Max, S::F64, S::F64) => Self::MaxF64,
            (AggregateFunction::Min, S::Utf8, S::Utf8) => Self::MinUtf8,
            (AggregateFunction::Max, S::Utf8, S::Utf8) => Self::MaxUtf8,
            _ => return None,
        })
    }

    /// The type of the input cells, and the layout they are read in.
    fn input(self) -> (ScalarType, DataType) {
        match self {
            Self::SumI64 | Self::AvgI64 | Self::MinI64 | Self::MaxI64 => (ScalarType::I64, DataType::Int64),
            Self::SumF64 | Self::SqlSumF64 | Self::AvgF64 | Self::MinF64 | Self::MaxF64 => (ScalarType::F64, DataType::Float64),
            Self::MinUtf8 | Self::MaxUtf8 => (ScalarType::Utf8, DataType::Utf8),
        }
    }

    fn is_min(self) -> bool { matches!(self, Self::MinI64 | Self::MinF64 | Self::MinUtf8) }

    fn storage(self) -> AccStorage {
        match self {
            Self::SumI64 | Self::AvgI64 => AccStorage::Linear { sums: Vec::new(), counts: Vec::new() },
            Self::SumF64 | Self::SqlSumF64 | Self::AvgF64 => AccStorage::ExactFloat { sums: Vec::new(), fraction_bytes: 0 },
            Self::MinI64 | Self::MaxI64 => AccStorage::I64 { values: Vec::new(), valid: Vec::new() },
            Self::MinF64 | Self::MaxF64 => AccStorage::F64 { values: Vec::new(), valid: Vec::new() },
            Self::MinUtf8 | Self::MaxUtf8 => AccStorage::Utf8 { values: Vec::new(), string_bytes: 0 },
        }
    }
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
    /// An accumulator when the aggregate and its declared types qualify for flat columnar accumulation.
    pub(crate) fn try_new(
        aggregate: &AggregateExpr,
        types: &AggregateTypes,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        VectorizedKind::of(&aggregate.function, without_nullability(types.input()), without_nullability(types.output_type()))
            .map(|kind| Self::empty(kind, memory)).transpose()
    }

    fn empty(kind: VectorizedKind, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { kind, storage: kind.storage(), memory: Arc::clone(memory), reservation: memory.reserve(0)? })
    }

    pub(crate) fn new_empty_like(&self) -> Result<Self> { Self::empty(self.kind, &self.memory) }

    pub(crate) fn is_f64_extremum(&self) -> bool {
        matches!(self.kind, VectorizedKind::MinF64 | VectorizedKind::MaxF64)
    }

    pub(crate) fn can_accumulate(&self, batch: &ColumnBatch, argument: Option<usize>) -> bool {
        self.input(batch, argument).is_some()
    }

    /// The argument's cells when they are flat and have this accumulator's type or the null type.
    fn input<'a>(&self, batch: &'a ColumnBatch, argument: Option<usize>) -> Option<&'a dyn Array> {
        let (array, logical) = flat(batch.columns.get(argument?)?, batch.len)?;
        if array.data_type() == &DataType::Null { return Some(array); }
        let (scalar, layout) = self.kind.input();
        let declared = logical.is_none_or(|logical| without_nullability(logical) == &LogicalType::Scalar(scalar));
        (declared && array.data_type() == &layout).then_some(array)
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

    /// Sets the reservation to what the groups hold now.
    fn settle(&mut self) -> Result<()> {
        let bytes = self.storage_bytes_for(self.len())?;
        let lease = crate::sole(&mut self.reservation)?;
        if bytes > lease.bytes() { lease.grow_to(bytes) } else { lease.shrink_to(bytes) }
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
        self.try_accumulate_placed(batch, argument, mapping, filter, group_count, None, work)
    }

    /// [`Self::try_accumulate`] that also keeps, for a DOUBLE extremum, the input row of each group's winner. `winners`
    /// holds those rows and the input row of the batch's first row. A parallel merge reads them to keep the first of
    /// two values the order ties.
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
    fn try_accumulate_placed(
        &mut self,
        batch: &ColumnBatch,
        argument: Option<usize>,
        mapping: GroupMapping<'_>,
        filter: Option<&PredicateSelection>,
        group_count: usize,
        mut winners: Option<(&mut Vec<usize>, usize)>,
        work: &impl BatchWork,
    ) -> Result<bool> {
        let Some(array) = self.input(batch, argument) else { return Ok(false) };
        self.ensure(group_count)?;
        if let Some((rows, _)) = &mut winners && rows.len() < group_count { rows.resize(group_count, usize::MAX); }
        // Every aggregate here skips a NULL.
        if batch.len == 0 || array.data_type() == &DataType::Null { return Ok(true); }
        let is_min = self.kind.is_min();
        match &mut self.storage {
            AccStorage::Linear { sums, counts } => {
                let cells = array.as_primitive::<Int64Type>();
                accumulate_integer_sum(sums, counts, cells.values(), cells.nulls(), mapping, filter, work)?;
            }
            AccStorage::ExactFloat { sums, fraction_bytes } => {
                let cells = array.as_primitive::<Float64Type>();
                let added = accumulate_exact_float_sum(sums, cells.values(), cells.nulls(), mapping, filter, work)?;
                if added > 0 {
                    *fraction_bytes = fraction_bytes.checked_add(added).ok_or_else(agg_size_error)?;
                    self.settle()?;
                }
            }
            AccStorage::I64 { values, valid } => {
                let cells = array.as_primitive::<Int64Type>();
                accumulate_extremum(values, valid, cells.values(), cells.nulls(), mapping, filter, is_min, work,
                    |value, kept| scalar_order::integers(value.into(), kept.into()), |_, _| {})?;
            }
            AccStorage::F64 { values, valid } => {
                let cells = array.as_primitive::<Float64Type>();
                accumulate_extremum(values, valid, cells.values(), cells.nulls(), mapping, filter, is_min, work,
                    |value: f64, kept: f64| scalar_order::floats(value.to_bits(), kept.to_bits()),
                    |row, group| if let Some((rows, first)) = &mut winners { rows[group] = *first + row; })?;
            }
            AccStorage::Utf8 { values, string_bytes } => {
                let delta = accumulate_extremum_utf8(values, array.as_string::<i32>(), mapping, filter, is_min, work)?;
                if delta != 0 {
                    *string_bytes = (*string_bytes as isize + delta) as usize;
                    self.settle()?;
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
            (VectorizedKind::SumF64 | VectorizedKind::SqlSumF64 | VectorizedKind::AvgF64, AccStorage::ExactFloat { sums, .. }) => {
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
            _ => return Err(storage_mismatch()),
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
        let average = matches!(self.kind, VectorizedKind::AvgI64 | VectorizedKind::AvgF64);
        let sql_sum = self.kind == VectorizedKind::SqlSumF64;
        let memory = work.memory();
        match self.storage {
            AccStorage::Linear { sums, counts } if average => {
                // The exact quotient rounds once, by the scalar path's own answer.
                emit::<Float64Type>(sums.iter().zip(&counts)
                    .map(|(&sum, &count)| Ok(LinearSum::integers(sum, i128::from(count)).average())), field, memory)
            }
            AccStorage::Linear { sums, counts } => {
                // One narrowing per group: a signed intermediate never refuses.
                emit::<Int64Type>(sums.iter().zip(&counts).map(|(&sum, &count)| {
                    sum_total::integer_total(i128::from(count), sum)
                        .map(|sum| sum_total::narrow(sum, i64::MIN.into(), i64::MAX.into()).map(|sum| sum as i64).ok_or_else(overflow))
                        .transpose()
                }), field, memory)
            }
            AccStorage::ExactFloat { sums, .. } => emit::<Float64Type>(sums.iter().map(|sum| Ok(if average {
                sum.average()
            } else {
                match sum.total() {
                    Total::Empty => None,
                    Total::Integer(value) => Some(value as f64),
                    Total::Float(value) if sql_sum && value.is_infinite() && !sum.is_special() => return Err(overflow()),
                    Total::Float(value) => Some(value),
                }
            })), field, memory),
            AccStorage::I64 { values, valid } =>
                emit::<Int64Type>(values.iter().zip(&valid).map(|(&value, &valid)| Ok((valid != 0).then_some(value))), field, memory),
            AccStorage::F64 { values, valid } =>
                emit::<Float64Type>(values.iter().zip(&valid).map(|(&value, &valid)| Ok((valid != 0).then_some(value))), field, memory),
            AccStorage::Utf8 { values, .. } => emit_text(&values, memory),
        }
    }

    /// Deterministically merges a worker's partial accumulator `other` into
    /// `self`, mapping each local group `lgid` via `id_map` (or `0 -> 0` when
    /// `id_map` is `None` for global aggregates).
    ///
    /// MIN and MAX offer `other`'s answer to `self`'s as one more value through the verified rule
    /// `extremum::replaces`, so merging the parts answers what one fold over the whole input does (Lean
    /// `RTDB.Read.WholeAggregate.extremum_append`, `keep`). DOUBLE answers tracked with their rows order by the value
    /// and then by the row, the earlier row first, which is the serial fold's tie.
    #[allow(clippy::indexing_slicing, reason = "`id_map` names a group for each group of `other`, below `dst_groups`, to which the states were sized.")]
    pub(crate) fn merge_from(
        &mut self,
        other: Self,
        id_map: Option<&[u32]>,
        dst_groups: usize,
        mut f64_tie: Option<(&mut [usize], &[usize])>,
    ) -> Result<()> {
        debug_assert_eq!(self.kind, other.kind);
        self.ensure(dst_groups)?;
        let group = |local: usize| id_map.map_or(local, |map| map[local] as usize);
        let is_min = self.kind.is_min();
        match (&mut self.storage, other.storage) {
            (
                AccStorage::Linear { sums, counts },
                AccStorage::Linear { sums: src_sums, counts: src_counts },
            ) => {
                for (lgid, (s, c)) in src_sums.into_iter().zip(src_counts).enumerate() {
                    if c == 0 {
                        continue;
                    }
                    let g = group(lgid);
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
                    let g = group(lgid);
                    let before = sums[g].retained_bytes();
                    sums[g].merge(&s);
                    let after = sums[g].retained_bytes();
                    if after > before {
                        added_bytes = added_bytes.saturating_add(after - before);
                    }
                }
                if added_bytes > 0 {
                    *fraction_bytes = fraction_bytes.checked_add(added_bytes).ok_or_else(agg_size_error)?;
                    self.settle()?;
                }
            }
            (
                AccStorage::I64 { values, valid },
                AccStorage::I64 { values: src_vals, valid: src_valid },
            ) => {
                for (lgid, (v, ok)) in src_vals.into_iter().zip(src_valid).enumerate() {
                    if ok == 0 {
                        continue;
                    }
                    let g = group(lgid);
                    // The later part's answer is one more value offered to the earlier part's (`extremum_append`).
                    if extremum::replaces((valid[g] != 0).then(|| scalar_order::integers(v.into(), values[g].into())), is_min) {
                        values[g] = v;
                        valid[g] = 1;
                    }
                }
            }
            (
                AccStorage::F64 { values, valid },
                AccStorage::F64 { values: src_vals, valid: src_valid },
            ) => {
                for (lgid, (v, ok)) in src_vals.into_iter().zip(src_valid).enumerate() {
                    if ok == 0 {
                        continue;
                    }
                    let g = group(lgid);
                    let src_row = f64_tie.as_ref().map_or(usize::MAX, |(_, sr)| sr[lgid]);
                    // Values tracked with their rows order by the value, then the earlier row first (so a tie keeps
                    // the earlier row, as the serial fold does): `extremum_append` over (value, row) pairs.
                    let candidate = (valid[g] != 0).then(|| {
                        let rows = f64_tie.as_ref().map_or(Order::Equal, |(dst_rows, _)| {
                            let earlier = scalar_order::integers(src_row as i128, dst_rows[g] as i128);
                            if is_min { earlier } else { scalar_order::reversed(earlier) }
                        });
                        scalar_order::then(scalar_order::floats(v.to_bits(), values[g].to_bits()), rows)
                    });
                    if extremum::replaces(candidate, is_min) {
                        values[g] = v;
                        valid[g] = 1;
                        if let Some((dst_rows, _)) = &mut f64_tie {
                            dst_rows[g] = src_row;
                        }
                    }
                }
            }
            (
                AccStorage::Utf8 { values, string_bytes },
                AccStorage::Utf8 { values: src_vals, .. },
            ) => {
                let mut byte_delta = 0isize;
                for (lgid, candidate) in src_vals.into_iter().enumerate() {
                    let Some(cand) = candidate else { continue; };
                    let g = group(lgid);
                    let beats = extremum::replaces(
                        values[g].as_ref().map(|prev| Order::from(lex_native::compare(cand.as_bytes(), prev.as_bytes()))),
                        is_min,
                    );
                    if beats { byte_delta += replace_text(&mut values[g], cand); }
                }
                if byte_delta != 0 {
                    *string_bytes = (*string_bytes as isize + byte_delta) as usize;
                    self.settle()?;
                }
            }
            _ => return Err(storage_mismatch()),
        }
        drop(other.reservation);
        Ok(())
    }
}

/// The column of one number for each group. A group without a number is NULL, and the type is nullable only when one is.
fn emit<T: ArrowPrimitiveType>(
    cells: impl ExactSizeIterator<Item = Result<Option<T::Native>>>,
    field: &PlanField,
    memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let mut values = Vec::with_capacity(cells.len());
    let mut valid = Vec::with_capacity(cells.len());
    for cell in cells {
        let cell = cell?;
        valid.push(cell.is_some());
        values.push(cell.unwrap_or_default());
    }
    let has_null = valid.contains(&false);
    let logical = if has_null { field.data_type.clone().maybe() } else { field.data_type.clone() };
    let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
    let array: ArrayRef = Arc::new(PrimitiveArray::<T>::new(ScalarBuffer::from(values), has_null.then(|| NullBuffer::from(valid))));
    let charge = memory.reserve(array.get_array_memory_size().saturating_add(256))?;
    Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
}

/// The column of one text for each group, or of nulls when no group has one.
fn emit_text(values: &[Option<String>], memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    let present = values.iter().flatten().count();
    let logical = match present {
        0 => LogicalType::Null,
        _ if present < values.len() => LogicalType::Scalar(ScalarType::Utf8).maybe(),
        _ => LogicalType::Scalar(ScalarType::Utf8),
    };
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    if present == 0 {
        let charge = memory.reserve(256)?;
        return Ok((Column::Arrow { array: Arc::new(NullArray::new(values.len())), field, logical: Some(logical) }, charge));
    }
    let total_bytes: usize = values.iter().flatten().map(String::len).sum();
    if total_bytes > i32::MAX as usize {
        return Err(agg_size_error());
    }
    let charge = memory.reserve(
        total_bytes
            .saturating_add(values.len().saturating_add(1).saturating_mul(size_of::<i32>()))
            .saturating_add(values.len().div_ceil(8))
            .saturating_add(512),
    )?;
    let mut builder = arrow_array::builder::StringBuilder::with_capacity(values.len(), total_bytes);
    for value in values { builder.append_option(value.as_deref()); }
    Ok((Column::Arrow { array: Arc::new(builder.finish()), field, logical: Some(logical) }, charge))
}

/// Adds each selected non-null float into `LinearSum` exact superaccumulators
/// and returns the total newly allocated `ExactSum` fraction bytes.
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
fn accumulate_exact_float_sum(
    sums: &mut [LinearSum],
    values: &[f64],
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
) -> Result<usize> {
    let mut added_bytes = 0usize;
    for_each_kept(values.len(), nulls, mapping, filter, work, |row, group| {
        let sum = &mut sums[group];
        let before = sum.retained_bytes();
        sum.add_float(values[row], 1);
        added_bytes = added_bytes.saturating_add(sum.retained_bytes().saturating_sub(before));
    })?;
    Ok(added_bytes)
}

// ============================================================================
// Tight primitive-slice accumulation loops
// ============================================================================

fn storage_mismatch() -> Anomaly { crate::broken("An accumulator and its input have different storage") }

fn overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

/// Adds each selected non-null value exactly and counts it.
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
fn accumulate_integer_sum(
    sums: &mut [i128],
    counts: &mut [i64],
    values: &[i64],
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
) -> Result<()> {
    if let GroupMapping::Global(_) = mapping {
        let (mut sum, mut count) = (sums[0], counts[0]);
        for_each_kept(values.len(), nulls, mapping, filter, work, |row, _| {
            sum = sum.wrapping_add(i128::from(values[row]));
            count += 1;
        })?;
        (sums[0], counts[0]) = (sum, count);
        return Ok(());
    }
    for_each_kept(values.len(), nulls, mapping, filter, work, |row, group| {
        sums[group] = sums[group].wrapping_add(i128::from(values[row]));
        counts[group] += 1;
    })
}

/// Folds one batch into MIN (`is_min`) or MAX accumulators. Each present row the filter keeps is offered to its group
/// under the verified rule `extremum::replaces` (Lean `Aggregates.replaces`): the first value is taken and a later one
/// only when `order` puts it strictly below (MIN) or above (MAX) the candidate, so a tie keeps the earlier value. The
/// fold is `Aggregates.extremum` of the group's inputs, so `extremum_none_iff`, `extremum_mem`, `extremum_least` and
/// `extremum_greatest` hold of it. `won` gets the row and the group of each value taken.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
fn accumulate_extremum<T: Copy>(
    out: &mut [T],
    valid: &mut [u8],
    values: &[T],
    nulls: Option<&NullBuffer>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    is_min: bool,
    work: &impl BatchWork,
    order: impl Fn(T, T) -> Order,
    mut won: impl FnMut(usize, usize),
) -> Result<()> {
    for_each_kept(values.len(), nulls, mapping, filter, work, |row, group| {
        let candidate = (valid[group] != 0).then(|| order(values[row], out[group]));
        if extremum::replaces(candidate, is_min) {
            out[group] = values[row];
            valid[group] = 1;
            won(row, group);
        }
    })
}

/// Puts `text` in a group and returns by how many bytes the group grows.
fn replace_text(kept: &mut Option<String>, text: String) -> isize {
    let grown = text.len() as isize - kept.as_ref().map_or(0, String::len) as isize;
    *kept = Some(text);
    grown
}

/// Returns net delta in retained string bytes across all groups. Each row is decided by `extremum::replaces` over the
/// byte order of the text, as `accumulate_extremum` decides numbers.
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
fn accumulate_extremum_utf8(
    out: &mut [Option<String>],
    arr: &StringArray,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    is_min: bool,
    work: &impl BatchWork,
) -> Result<isize> {
    let beats = |text: &str, kept: Option<&str>| extremum::replaces(
        kept.map(|kept| Order::from(lex_native::compare(text.as_bytes(), kept.as_bytes()))), is_min,
    );
    if let GroupMapping::Global(_) = mapping {
        // The winner stays borrowed over the batch, so a batch copies at most one text.
        let mut winner: Option<&str> = None;
        for_each_kept(arr.len(), arr.nulls(), mapping, filter, work, |row, _| {
            let text = arr.value(row);
            if beats(text, winner.or(out[0].as_deref())) { winner = Some(text); }
        })?;
        return Ok(winner.map_or(0, |text| replace_text(&mut out[0], text.to_owned())));
    }
    let mut byte_delta = 0isize;
    for_each_kept(arr.len(), arr.nulls(), mapping, filter, work, |row, group| {
        let text = arr.value(row);
        if beats(text, out[group].as_deref()) { byte_delta += replace_text(&mut out[group], text.to_owned()); }
    })?;
    Ok(byte_delta)
}

// ============================================================================
// Part 3: Morsel-Driven Parallel Global & Two-Phase GROUP BY Orchestration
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
                    let lease = crate::sole(reservation)?;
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
                        let winners = f64_best_rows.as_mut().map(|rows| (rows, range.start));
                        let ok = acc.try_accumulate_placed(&view, *argument, mapping, sel.as_ref(), 1, winners, &work)?;
                        if !ok {
                            return Ok(MorselOutcome::Fallback);
                        }
                    }
                    _ => return Err(storage_mismatch()),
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
                    let count = crate::grouped::state_at(&mut counts.values, 0)?;
                    *count = values.iter().fold(*count, |count, &more| count.wrapping_add(more));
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
                _ => return Err(storage_mismatch()),
            }
        }
    }
    Ok(true)
}

struct WorkerGroupState {
    table: GroupTable,
    first_row: Vec<usize>,
    first_row_res: Arc<MemoryReservation>,
    aggs: Vec<WorkerAggState>,
    mapping: Vec<i32>,
    _mapping_res: Arc<MemoryReservation>,
}

/// Parallel two-phase morsel-driven `GROUP BY` + vectorized aggregation.
///
/// Phase 1: Scoped workers steal morsels via `AtomicUsize` in strictly increasing
/// global row order, building thread-local `GroupTable` + partial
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
    global_table: &mut GroupTable,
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
            let Some(table) = global_table.new_empty_like() else {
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
                Err(e) if e.is_memory_exhausted() => return Ok(MorselOutcome::Fallback),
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
                Err(e) if e.is_memory_exhausted() && spill_allowance.is_some() => {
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
                Err(e) if e.is_memory_exhausted() && spill_allowance.is_some() => {
                    return Ok(MorselOutcome::Fallback);
                }
                Err(e) => return Err(e),
            }
            let first_row_bytes = state.first_row.capacity().saturating_mul(size_of::<usize>());
            let lease = crate::sole(&mut state.first_row_res)?;
            if first_row_bytes > lease.bytes() {
                if let Err(e) = lease.grow_to(first_row_bytes) {
                    if e.is_memory_exhausted() && spill_allowance.is_some() {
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
                    if e.is_memory_exhausted() && spill_allowance.is_some() {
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
                        let winners = f64_best_rows.as_mut().map(|rows| (rows, row_offset));
                        let res = acc.try_accumulate_placed(&view, *argument, mapping, sel.as_ref(), local_groups, winners, &work);
                        match res {
                            Ok(true) => {}
                            Ok(false) => return Ok(MorselOutcome::Fallback),
                            Err(e) if e.is_memory_exhausted() && spill_allowance.is_some() => {
                                return Ok(MorselOutcome::Fallback);
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    _ => return Err(storage_mismatch()),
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
        for ((worker, cursor), id_map) in workers.iter().zip(&mut cursors).zip(&mut id_maps) {
            if let Some(&row) = worker.first_row.get(*cursor) && row < best_row {
                best_row = row;
                best_w = Some((worker, cursor, id_map));
            }
        }
        let Some((worker, cursor, id_map)) = best_w else { break; };
        let ggid = global_table.insert_from_table(&worker.table, *cursor)?;
        *cursor += 1;
        id_map.push(ggid as u32);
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
                    for (row, &ok) in rows.iter_mut().zip(valid) {
                        if ok != 0 { *row = 0; }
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
                    if values.len() > id_map.len() { return Err(crate::broken("A worker group has no merged group")); }
                    for (v, &group) in values.into_iter().zip(id_map) {
                        let count = crate::grouped::state_at(&mut counts.values, group as usize)?;
                        *count = count.wrapping_add(v);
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
                _ => return Err(storage_mismatch()),
            }
        }
    }

    Ok(true)
}
