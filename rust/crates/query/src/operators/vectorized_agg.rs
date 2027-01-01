//! Vectorized columnar aggregations.
//!
//! Provides:
//! - Direct O(1) / primitive-slice accumulation for `COUNT(*)`, `COUNT(col)`,
//!   `SUM(i64/f64)`, `AVG(i64/f64)`, `MIN(i64/f64/utf8)`, `MAX(i64/f64/utf8)`, `EVERY` and `ANY`.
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

use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, BooleanArray, NullArray, PrimitiveArray, StringArray};
use arrow_buffer::{NullBuffer, NullBufferBuilder, ScalarBuffer};
use arrow_schema::DataType;
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use rtdb_columnar::{BatchWork, Column, ColumnBatch, PredicateSelection};
use rtdb_lang::junction;
use rtdb_plan::{AggregateExpr, AggregateFunction, Field as PlanField};
use rtdb_storage_encoding::exact_sum::{LinearSum, Total};
use {
    rtdb_value::{
        error::{Anomaly, Result},
        errors::OVERFLOW_ERROR,
        lex_native,
        scalar_order,
    },
    rtdb_scalar::truth::Order,
    rtdb_scalar::{
        extremum,
        sum_total,
    },
    rtdb_storage_encoding::{
        logical::{LogicalType, ScalarType},
        value::Value,
    },
};

use super::operator_work::{AggregateWork, PageFilters};
use super::errors::agg_size_error;
use super::aggregate_types::{Fold, VectorizedKind, input_of, kind_of};
use super::arrow_window::ArrowWindow;
use super::flat_keys::flat_window;
use super::group_order::{Merge, Step};
use super::group_table::GroupTable;
use super::grouped::{GroupMapping, GroupStates, ScalarGroups, state_at};
use super::part_merge::{refuses, wins};
use super::morsel::{
    MorselConfig, MorselOutcome, ScopedMorselWork, run_morsel_workers, slice_arrow_batch_readonly,
};
use super::reduction::{AggregateTypes, ScalarState, without_nullability};
use super::vectorized_agg_step::{self, TextNullability};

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
    Present(ArrowWindow<&'a NullBuffer>),
}

/// The rows that `COUNT(*)` or `COUNT(col)` reads of a batch, or `None` when the column has no flat layout.
fn counted_rows(batch: &ColumnBatch, all: bool, argument: Option<usize>) -> Option<CountedRows<'_>> {
    if all { return Some(CountedRows::All); }
    let (array, _) = flat_window(batch.columns.get(argument?)?, batch.len)?;
    if !is_flat_null_exact_type(array.data_type()) { return None; }
    if array.data_type() == &DataType::Null { return Some(CountedRows::None); }
    Some(present_nulls(array.nulls()).map_or(CountedRows::All, CountedRows::Present))
}

/// Whether `COUNT(*)` or `COUNT(col)` can run on the vectorized path.
pub(crate) fn can_accumulate_counts(batch: &ColumnBatch, all: bool, argument: Option<usize>) -> bool {
    counted_rows(batch, all, argument).is_some()
}

fn present_nulls(nulls: Option<ArrowWindow<&NullBuffer>>) -> Option<ArrowWindow<&NullBuffer>> {
    nulls.filter(|nulls| nulls.source_has_nulls())
}

/// Gives `take` the row and the group of every row that the filter keeps and whose cell is present. Whether there is a
/// filter, a null or a grouping is asked once and not for each row.
#[inline]
#[allow(clippy::indexing_slicing, reason = "A grouped page has one group number for each row.")]
fn for_each_kept(
    len: usize,
    nulls: Option<ArrowWindow<&NullBuffer>>,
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
    nulls: Option<ArrowWindow<&NullBuffer>>,
    group: impl Fn(usize) -> usize,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
    mut take: impl FnMut(usize, usize),
) -> Result<()> {
    if let Some(filter) = filter {
        filter.validate_len(len)?;
        if filter.is_empty() { return work.check_cancelled(); }
    }
    let selected = filter.filter(|filter| !filter.is_all()).map(|filter| filter.mask().values().bit_chunks());
    let present = present_nulls(nulls).map(|nulls| nulls.inner().bit_chunks());
    match (selected, present) {
        (None, None) => {
            for start in (0..len).step_by(1024) {
                work.check_cancelled()?;
                for row in start..start.saturating_add(1024).min(len) { take(row, group(row)); }
            }
            Ok(())
        }
        (Some(bits), None) | (None, Some(bits)) =>
            for_each_masked(len, bits.iter_padded(), group, work, take),
        (Some(filter), Some(valid)) => {
            let words = filter.iter_padded().zip(valid.iter_padded()).map(|(a, b)| a & b);
            for_each_masked(len, words, group, work, take)
        }
    }
}

/// Arrow masks can start at different bit offsets. Each iterator aligns its own words and clears its last word's tail.
#[inline]
fn for_each_masked(
    len: usize,
    words: impl Iterator<Item = u64>,
    group: impl Fn(usize) -> usize,
    work: &impl BatchWork,
    mut take: impl FnMut(usize, usize),
) -> Result<()> {
    for (index, mut bits) in words.take(len.div_ceil(64)).enumerate() {
        let start = index * 64;
        work.check_cancelled_at(start)?;
        if vectorized_agg_step::full_mask(bits) {
            for row in start..start + 64 { take(row, group(row)); }
        } else {
            while let Some(rest) = vectorized_agg_step::mask_remainder(bits) {
                let row = start + bits.trailing_zeros() as usize;
                take(row, group(row));
                bits = rest;
            }
        }
    }
    Ok(())
}

fn count_filtered_nulls(sel: &PredicateSelection, nulls: ArrowWindow<&NullBuffer>, work: &impl BatchWork) -> Result<usize> {
    let mut total = 0usize;
    let sel_chunks = sel.mask().values().bit_chunks();
    let null_chunks = nulls.inner().bit_chunks();
    for (idx, (a, b)) in sel_chunks.iter().zip(null_chunks.iter()).enumerate() {
        if idx & 15 == 0 { work.check_cancelled()?; }
        total += (a & b).count_ones() as usize;
    }
    if sel_chunks.remainder_len() > 0 {
        total += (sel_chunks.remainder_bits() & null_chunks.remainder_bits()).count_ones() as usize;
    }
    Ok(total)
}

fn global_count_delta(
    len: usize, filter: Option<&PredicateSelection>, col_nulls: Option<ArrowWindow<&NullBuffer>>, work: &impl BatchWork,
) -> Result<usize> {
    match (filter, col_nulls) {
        (None, None) => Ok(len),
        (Some(sel), None) => Ok(sel.count()),
        (None, Some(nulls)) => Ok(len - nulls.null_count()),
        (Some(sel), Some(nulls)) => count_filtered_nulls(sel, nulls, work),
    }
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
    if len == 0 { return Ok(true); }
    let col_nulls = match counted_rows(batch, all, argument) {
        None => return Ok(false),
        Some(CountedRows::None) => return Ok(true),
        Some(CountedRows::All) => None,
        Some(CountedRows::Present(nulls)) => Some(nulls),
    };
    match mapping {
        GroupMapping::Global(_) => {
            let delta = global_count_delta(len, filter, col_nulls, work)?;
            counts[0] = counts[0].wrapping_add(delta as i64);
        }
        GroupMapping::Grouped(_) => {
            for_each_kept(len, col_nulls, mapping, filter, work, |_, group| counts[group] = counts[group].wrapping_add(1))?;
        }
    }
    Ok(true)
}

// ============================================================================
// Part 2: Flat MemoryBudget-accounted Vectorized Accumulators
// ============================================================================

impl VectorizedKind {
    fn of(function: &AggregateFunction, input: &LogicalType, output: &LogicalType) -> Option<Self> {
        let (LogicalType::Scalar(input), LogicalType::Scalar(output)) = (input, output) else { return None };
        kind_of(match function {
            AggregateFunction::Sum => Fold::Sum,
            AggregateFunction::SqlSum => Fold::SqlSum,
            AggregateFunction::Average => Fold::Average,
            AggregateFunction::Min => Fold::Min,
            AggregateFunction::Max => Fold::Max,
            AggregateFunction::Every => Fold::Every,
            AggregateFunction::Any => Fold::Any,
            // Page-backed aggregates retain selected positions across batches.
            AggregateFunction::ArrayAgg | AggregateFunction::VecAgg | AggregateFunction::Percentile { .. }
            | AggregateFunction::StExtent | AggregateFunction::StCollect | AggregateFunction::StUnion | AggregateFunction::StMakeLine
            | AggregateFunction::Count | AggregateFunction::CountStar
            | AggregateFunction::VariancePopulation | AggregateFunction::VarianceSample
            | AggregateFunction::StddevPopulation | AggregateFunction::StddevSample => return None,
        }, input, output)
    }

    fn is_min(self) -> bool { matches!(self, Self::MinI64 | Self::MinF64 | Self::MinUtf8) }

    fn storage(self) -> AccStorage {
        match self {
            Self::SumI64 | Self::AvgI64 => AccStorage::Linear { sums: Vec::new(), counts: Vec::new() },
            Self::SumF64 | Self::SqlSumF64 | Self::AvgF64 => AccStorage::ExactFloat { sums: Vec::new(), fraction_bytes: 0 },
            Self::MinI64 | Self::MaxI64 => AccStorage::I64 { values: Vec::new(), valid: Vec::new() },
            Self::MinF64 | Self::MaxF64 => AccStorage::F64 { values: Vec::new(), valid: Vec::new() },
            Self::MinUtf8 | Self::MaxUtf8 => AccStorage::Utf8 { values: Vec::new(), string_bytes: 0 },
            Self::Every | Self::Any => AccStorage::Boolean(Vec::new()),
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
    Boolean(Vec<Option<bool>>),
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
    fn input<'a>(&self, batch: &'a ColumnBatch, argument: Option<usize>) -> Option<ArrowWindow<&'a dyn Array>> {
        let (array, logical) = flat_window(batch.columns.get(argument?)?, batch.len)?;
        if array.data_type() == &DataType::Null { return Some(array); }
        let scalar = input_of(self.kind);
        let laid_out = matches!((&scalar, array.data_type()),
            (ScalarType::I64, DataType::Int64) | (ScalarType::F64, DataType::Float64) | (ScalarType::Utf8, DataType::Utf8)
            | (ScalarType::Bool, DataType::Boolean));
        let declared = logical.is_none_or(|logical| without_nullability(logical) == &LogicalType::Scalar(scalar));
        (declared && laid_out).then_some(array)
    }

    pub(crate) fn ensure(&mut self, count: usize) -> Result<()> {
        let Some(additional) = vectorized_agg_step::ensure_growth_needed(self.len(), count) else {
            return Ok(());
        };
        let bytes = self.storage_bytes_for(count)?;
        let reservation = self.memory.reserve(bytes)?;
        match &mut self.storage {
            AccStorage::Linear { sums, counts } => {
                sums.reserve_exact(additional);
                counts.reserve_exact(additional);
                sums.resize(count, 0);
                counts.resize(count, 0);
            }
            AccStorage::ExactFloat { sums, .. } => {
                sums.reserve_exact(additional);
                sums.resize_with(count, LinearSum::default);
            }
            AccStorage::I64 { values, valid } => {
                values.reserve_exact(additional);
                valid.reserve_exact(additional);
                values.resize(count, 0);
                valid.resize(count, 0);
            }
            AccStorage::F64 { values, valid } => {
                values.reserve_exact(additional);
                valid.reserve_exact(additional);
                values.resize(count, 0.0);
                valid.resize(count, 0);
            }
            AccStorage::Utf8 { values, .. } => {
                values.reserve_exact(additional);
                values.resize(count, None);
            }
            AccStorage::Boolean(values) => {
                values.reserve_exact(additional);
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
            AccStorage::Boolean(values) => values.len(),
        }
    }

    fn storage_bytes_for(&self, count: usize) -> Result<usize> {
        let bytes = match &self.storage {
            AccStorage::Linear { .. } => vectorized_agg_step::flat_pair_bytes(count, size_of::<i128>() + size_of::<i64>()),
            AccStorage::ExactFloat { fraction_bytes, .. } =>
                vectorized_agg_step::flat_plus_extra_bytes(count, size_of::<LinearSum>(), *fraction_bytes),
            AccStorage::I64 { .. } => vectorized_agg_step::flat_pair_bytes(count, size_of::<i64>() + size_of::<u8>()),
            AccStorage::F64 { .. } => vectorized_agg_step::flat_pair_bytes(count, size_of::<f64>() + size_of::<u8>()),
            AccStorage::Utf8 { string_bytes, .. } =>
                vectorized_agg_step::flat_plus_extra_bytes(count, size_of::<Option<String>>(), *string_bytes),
            AccStorage::Boolean(_) => vectorized_agg_step::flat_pair_bytes(count, size_of::<Option<bool>>()),
        };
        bytes.ok_or_else(agg_size_error)
    }

    /// Sets the reservation to what the groups hold now.
    fn settle(&mut self) -> Result<()> {
        let bytes = self.storage_bytes_for(self.len())?;
        let lease = super::sole(&mut self.reservation)?;
        lease.settle_to(bytes)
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

    #[allow(clippy::too_many_arguments)]
    fn accumulate_storage(
        &mut self,
        array: ArrowWindow<&dyn Array>,
        mapping: GroupMapping<'_>,
        filter: Option<&PredicateSelection>,
        winners: Option<(&mut PaidVec<usize>, usize)>,
        work: &impl BatchWork,
    ) -> Result<bool> {
        let is_min = self.kind.is_min();
        match &mut self.storage {
            AccStorage::Linear { sums, counts } => {
                let cells = array.primitives::<Int64Type>().ok_or_else(storage_mismatch)?;
                accumulate_integer_sum(sums, counts, cells, array.nulls(), mapping, filter, work)?;
                Ok(false)
            }
            AccStorage::ExactFloat { sums, fraction_bytes } =>
                accumulate_exact_float_storage(sums, fraction_bytes, array, mapping, filter, work),
            AccStorage::I64 { values, valid } => {
                let cells = array.primitives::<Int64Type>().ok_or_else(storage_mismatch)?;
                accumulate_extremum(values, valid, cells, array.nulls(), mapping, filter, is_min, work,
                    |value, kept| scalar_order::integers(value.into(), kept.into()), |_, _| {})?;
                Ok(false)
            }
            AccStorage::F64 { values, valid } =>
                accumulate_f64_storage(values, valid, array, mapping, filter, is_min, winners, work),
            AccStorage::Utf8 { values, string_bytes } =>
                accumulate_utf8_storage(values, string_bytes, array, mapping, filter, is_min, work),
            AccStorage::Boolean(values) => {
                let cells = array.downcast::<BooleanArray>().ok_or_else(storage_mismatch)?;
                accumulate_boolean(values, cells, mapping, filter, self.kind == VectorizedKind::Every, work)?;
                Ok(false)
            }
        }
    }

    /// [`Self::try_accumulate`] that also keeps, for a DOUBLE extremum, the input row of each group's winner. `winners`
    /// holds those rows and the input row of the batch's first row. A parallel merge reads them to keep the first of
    /// two values the order ties.
    #[allow(clippy::too_many_arguments)]
    fn try_accumulate_placed(
        &mut self,
        batch: &ColumnBatch,
        argument: Option<usize>,
        mapping: GroupMapping<'_>,
        filter: Option<&PredicateSelection>,
        group_count: usize,
        mut winners: Option<(&mut PaidVec<usize>, usize)>,
        work: &impl BatchWork,
    ) -> Result<bool> {
        let Some(array) = self.input(batch, argument) else { return Ok(false) };
        self.ensure(group_count)?;
        if let Some((rows, _)) = &mut winners { rows.fill_to(group_count, usize::MAX)?; }
        // Every aggregate here skips a NULL.
        if batch.len == 0 || array.data_type() == &DataType::Null { return Ok(true); }
        if self.accumulate_storage(array, mapping, filter, winners, work)? {
            self.settle()?;
        }
        Ok(true)
    }

    /// Losslessly converts this vectorized accumulator into `ScalarGroups` if a
    /// subsequent batch cannot take the vectorized fast path.
    pub(crate) fn into_scalar_groups(self) -> Result<ScalarGroups> {
        let len = self.len();
        let mut groups = ScalarGroups::new(&self.memory)?;
        groups.ensure(len)?;
        demote_storage(self.kind, self.storage, &mut groups, &self.memory)?;
        drop(self.reservation);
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
        for _ in (0..groups).step_by(1024) { work.check_cancelled()?; }
        let average = matches!(self.kind, VectorizedKind::AvgI64 | VectorizedKind::AvgF64);
        let sql_sum = self.kind == VectorizedKind::SqlSumF64;
        let memory = work.memory();
        match self.storage {
            AccStorage::Linear { sums, counts } if average => {
                let cells = sums.iter().zip(&counts)
                    .map(|(&sum, &count)| Ok(LinearSum::integers(sum, i128::from(count)).average()));
                emit_float(cells, field, memory)
            }
            AccStorage::Linear { sums, counts } => emit_integer_sum(sums, counts, field, self.reservation),
            AccStorage::ExactFloat { sums, .. } => emit_exact_float(&sums, average, sql_sum, field, memory),
            AccStorage::I64 { values, valid } => emit_valid::<Int64Type>(values, valid, field, self.reservation),
            AccStorage::F64 { values, valid } => emit_valid::<Float64Type>(values, valid, field, self.reservation),
            AccStorage::Utf8 { values, string_bytes } => emit_text(&values, string_bytes, memory),
            AccStorage::Boolean(values) => emit_boolean(values, field, self.reservation),
        }
    }

    /// Deterministically merges a worker's partial accumulator `other` into
    /// `self`, mapping each local group `lgid` via `id_map` (or `0 -> 0` when
    /// `id_map` is `None` for global aggregates).
    ///
    /// MIN and MAX offer `other`'s answer to `self`'s as one more value through the verified rule
    /// `extremum::replaces`, so merging the parts answers what one fold over the whole input does (Lean
    /// `RTDB.Read.WholeAggregate.extremum_append`, `keep`). Where two DOUBLE answers tie, the earlier row wins, as in the
    /// serial fold (`part_merge::wins`).
    pub(crate) fn merge_from(
        &mut self,
        other: Self,
        id_map: Option<&[u32]>,
        dst_groups: usize,
        f64_tie: Option<(&mut [usize], &[usize])>,
    ) -> Result<()> {
        debug_assert_eq!(self.kind, other.kind);
        self.ensure(dst_groups)?;
        let is_min = self.kind.is_min();
        let needs_settle = match (&mut self.storage, other.storage) {
            (AccStorage::Linear { sums, counts }, AccStorage::Linear { sums: src_sums, counts: src_counts }) => {
                merge_linear(sums, counts, src_sums, src_counts, id_map);
                false
            }
            (AccStorage::ExactFloat { sums, fraction_bytes }, AccStorage::ExactFloat { sums: src_sums, .. }) =>
                merge_exact_float(sums, fraction_bytes, src_sums, id_map)?,
            (AccStorage::I64 { values, valid }, AccStorage::I64 { values: src_vals, valid: src_valid }) => {
                merge_i64_extremum(values, valid, src_vals, src_valid, id_map, is_min);
                false
            }
            (AccStorage::F64 { values, valid }, AccStorage::F64 { values: src_vals, valid: src_valid }) => {
                merge_f64_extremum(values, valid, src_vals, src_valid, id_map, is_min, f64_tie);
                false
            }
            (AccStorage::Utf8 { values, string_bytes }, AccStorage::Utf8 { values: src_vals, .. }) =>
                merge_utf8_extremum(values, string_bytes, src_vals, id_map, is_min),
            (AccStorage::Boolean(values), AccStorage::Boolean(partial)) => {
                let every = self.kind == VectorizedKind::Every;
                for (local, value) in partial.into_iter().enumerate() {
                    if let Some(value) = value {
                        let slot = state_at(values, mapped_group(id_map, local))?;
                        *slot = Some(junction::joins(*slot, value, every));
                    }
                }
                false
            }
            _ => return Err(storage_mismatch()),
        };
        if needs_settle { self.settle()?; }
        drop(other.reservation);
        Ok(())
    }
}

fn demote_linear(average: bool, sums: Vec<i128>, counts: Vec<i64>, groups: &mut ScalarGroups, memory: &Arc<MemoryBudget>) -> Result<()> {
    for (dst, (sum, count)) in groups.values.iter_mut().zip(sums.into_iter().zip(counts)) {
        if count != 0 {
            if average { dst.count = count; }
            dst.accumulator = ScalarState::linear(LinearSum::integers(sum, i128::from(count)), memory)?;
        }
    }
    Ok(())
}

fn demote_exact_float(average: bool, sums: Vec<LinearSum>, groups: &mut ScalarGroups, memory: &Arc<MemoryBudget>) -> Result<()> {
    for (dst, sum) in groups.values.iter_mut().zip(sums) {
        if sum.contributors() != 0 {
            if average { dst.count = sum.contributors() as i64; }
            dst.accumulator = ScalarState::linear(sum, memory)?;
        }
    }
    Ok(())
}

fn accumulate_exact_float_storage(
    sums: &mut [LinearSum], fraction_bytes: &mut usize, array: ArrowWindow<&dyn Array>,
    mapping: GroupMapping<'_>, filter: Option<&PredicateSelection>, work: &impl BatchWork,
) -> Result<bool> {
    let cells = array.primitives::<Float64Type>().ok_or_else(storage_mismatch)?;
    let added = accumulate_exact_float_sum(sums, cells, array.nulls(), mapping, filter, work)?;
    if added > 0 { *fraction_bytes = fraction_bytes.checked_add(added).ok_or_else(agg_size_error)?; }
    Ok(added > 0)
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
fn accumulate_f64_storage(
    values: &mut [f64], valid: &mut [u8], array: ArrowWindow<&dyn Array>,
    mapping: GroupMapping<'_>, filter: Option<&PredicateSelection>, is_min: bool,
    mut winners: Option<(&mut PaidVec<usize>, usize)>, work: &impl BatchWork,
) -> Result<bool> {
    let cells = array.primitives::<Float64Type>().ok_or_else(storage_mismatch)?;
    accumulate_extremum(values, valid, cells, array.nulls(), mapping, filter, is_min, work,
        |value: f64, kept: f64| scalar_order::floats(value.to_bits(), kept.to_bits()),
        |row, group| if let Some((rows, first)) = &mut winners { rows[group] = *first + row; })?;
    Ok(false)
}

fn accumulate_utf8_storage(
    values: &mut [Option<String>], string_bytes: &mut usize, array: ArrowWindow<&dyn Array>,
    mapping: GroupMapping<'_>, filter: Option<&PredicateSelection>, is_min: bool, work: &impl BatchWork,
) -> Result<bool> {
    let cells = array.downcast::<StringArray>().ok_or_else(storage_mismatch)?;
    let delta = accumulate_extremum_utf8(values, cells, mapping, filter, is_min, work)?;
    if delta != 0 { *string_bytes = (*string_bytes as isize + delta) as usize; }
    Ok(delta != 0)
}

/// A validity byte or contributor count of zero marks an empty group.
fn validity_from_counts<T: Eq + From<u8>>(
    counts: &[T], charge: &mut Arc<MemoryReservation>,
) -> Result<Option<NullBuffer>> {
    let zero = T::from(0u8);
    if !counts.contains(&zero) { return Ok(None); }
    super::sole(charge)?.extend(PredicateSelection::bitmap_bound(counts.len()))?;
    Ok(Some(counts.iter().map(|count| count != &zero).collect()))
}

fn emit_valid<T: ArrowPrimitiveType>(
    values: Vec<T::Native>, valid: Vec<u8>, field: &PlanField, mut charge: Arc<MemoryReservation>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let nulls = validity_from_counts(&valid, &mut charge)?;
    drop(valid);
    primitive_result::<T>(values, nulls, field, charge)
}

fn demote_i64(values: Vec<i64>, valid: Vec<u8>, groups: &mut ScalarGroups) -> Result<()> {
    for (dst, (v, ok)) in groups.values.iter_mut().zip(values.into_iter().zip(valid)) {
        if ok != 0 { dst.accumulator = ScalarState::Integer(v); }
    }
    Ok(())
}

fn demote_f64(values: Vec<f64>, valid: Vec<u8>, groups: &mut ScalarGroups) -> Result<()> {
    for (dst, (v, ok)) in groups.values.iter_mut().zip(values.into_iter().zip(valid)) {
        if ok != 0 { dst.accumulator = ScalarState::F64(v); }
    }
    Ok(())
}

fn demote_utf8(values: Vec<Option<String>>, groups: &mut ScalarGroups, memory: &Arc<MemoryBudget>) -> Result<()> {
    for (dst, val) in groups.values.iter_mut().zip(values) {
        if let Some(s) = val { dst.accumulator = ScalarState::retain(Value::Utf8(s), memory)?; }
    }
    Ok(())
}

fn demote_storage(kind: VectorizedKind, storage: AccStorage, groups: &mut ScalarGroups, memory: &Arc<MemoryBudget>) -> Result<()> {
    match (kind, storage) {
        (VectorizedKind::SumI64 | VectorizedKind::AvgI64, AccStorage::Linear { sums, counts }) =>
            demote_linear(kind == VectorizedKind::AvgI64, sums, counts, groups, memory),
        (VectorizedKind::SumF64 | VectorizedKind::SqlSumF64 | VectorizedKind::AvgF64, AccStorage::ExactFloat { sums, .. }) =>
            demote_exact_float(kind == VectorizedKind::AvgF64, sums, groups, memory),
        (VectorizedKind::MinI64 | VectorizedKind::MaxI64, AccStorage::I64 { values, valid }) =>
            demote_i64(values, valid, groups),
        (VectorizedKind::MinF64 | VectorizedKind::MaxF64, AccStorage::F64 { values, valid }) =>
            demote_f64(values, valid, groups),
        (VectorizedKind::MinUtf8 | VectorizedKind::MaxUtf8, AccStorage::Utf8 { values, .. }) =>
            demote_utf8(values, groups, memory),
        (VectorizedKind::Every | VectorizedKind::Any, AccStorage::Boolean(values)) => {
            for (dst, value) in groups.values.iter_mut().zip(values) {
                if let Some(value) = value { dst.accumulator = ScalarState::Boolean(value); }
            }
            Ok(())
        }
        _ => Err(storage_mismatch()),
    }
}

/// Once validity is packed, the count slots can hold the once-narrowed answers.
fn emit_integer_sum(
    sums: Vec<i128>, mut counts: Vec<i64>, field: &PlanField, mut charge: Arc<MemoryReservation>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let nulls = validity_from_counts(&counts, &mut charge)?;
    for (count, sum) in counts.iter_mut().zip(sums) {
        if let Some(total) = sum_total::integer_total(i128::from(*count), sum) {
            *count = sum_total::narrow(total, i64::MIN.into(), i64::MAX.into()).ok_or_else(overflow)? as i64;
        }
    }
    primitive_result::<Int64Type>(counts, nulls, field, charge)
}

fn finish_exact_float_cell(sum: &LinearSum, average: bool, sql_sum: bool) -> Result<Option<f64>> {
    if average { return Ok(sum.average()); }
    match sum.total() {
        Total::Empty => Ok(None),
        Total::Integer(value) => Ok(Some(value as f64)),
        Total::Float(value) if refuses(sql_sum, value.is_infinite(), sum.is_special()) => Err(overflow()),
        Total::Float(value) => Ok(Some(value)),
    }
}

fn emit_exact_float(sums: &[LinearSum], average: bool, sql_sum: bool, field: &PlanField, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    emit_float(sums.iter().map(|sum| finish_exact_float_cell(sum, average, sql_sum)), field, memory)
}

#[allow(clippy::indexing_slicing, reason = "`id_map` names a group for each group of `other`, below `dst_groups`, to which the states were sized.")]
fn mapped_group(id_map: Option<&[u32]>, local: usize) -> usize {
    id_map.map_or(local, |map| map[local] as usize)
}

#[allow(clippy::indexing_slicing, reason = "`id_map` names a group for each group of `other`, below `dst_groups`, to which the states were sized.")]
fn merge_linear(sums: &mut [i128], counts: &mut [i64], src_sums: Vec<i128>, src_counts: Vec<i64>, id_map: Option<&[u32]>) {
    for (lgid, (s, c)) in src_sums.into_iter().zip(src_counts).enumerate() {
        if c == 0 { continue; }
        let g = mapped_group(id_map, lgid);
        sums[g] = sums[g].wrapping_add(s);
        counts[g] = counts[g].wrapping_add(c);
    }
}

#[allow(clippy::indexing_slicing, reason = "`id_map` names a group for each group of `other`, below `dst_groups`, to which the states were sized.")]
fn merge_exact_float(sums: &mut [LinearSum], fraction_bytes: &mut usize, src_sums: Vec<LinearSum>, id_map: Option<&[u32]>) -> Result<bool> {
    let mut added_bytes = 0usize;
    for (lgid, s) in src_sums.into_iter().enumerate() {
        if s.contributors() == 0 { continue; }
        let g = mapped_group(id_map, lgid);
        let before = sums[g].retained_bytes();
        sums[g].merge(&s);
        added_bytes = added_bytes.saturating_add(vectorized_agg_step::fraction_growth(before, sums[g].retained_bytes()));
    }
    if added_bytes > 0 { *fraction_bytes = fraction_bytes.checked_add(added_bytes).ok_or_else(agg_size_error)?; }
    Ok(added_bytes > 0)
}

#[allow(clippy::indexing_slicing, reason = "`id_map` names a group for each group of `other`, below `dst_groups`, to which the states were sized.")]
fn merge_i64_extremum(values: &mut [i64], valid: &mut [u8], src_vals: Vec<i64>, src_valid: Vec<u8>, id_map: Option<&[u32]>, is_min: bool) {
    for (lgid, (v, ok)) in src_vals.into_iter().zip(src_valid).enumerate() {
        if ok == 0 { continue; }
        let g = mapped_group(id_map, lgid);
        // The later part's answer is one more value offered to the earlier part's (`extremum_append`).
        if extremum::replaces((valid[g] != 0).then(|| scalar_order::integers(v.into(), values[g].into())), is_min) {
            values[g] = v;
            valid[g] = 1;
        }
    }
}

#[allow(clippy::indexing_slicing, reason = "`id_map` names a group for each group of `other`, below `dst_groups`, to which the states were sized.")]
fn merge_f64_extremum(
    values: &mut [f64], valid: &mut [u8], src_vals: Vec<f64>, src_valid: Vec<u8>,
    id_map: Option<&[u32]>, is_min: bool, mut f64_tie: Option<(&mut [usize], &[usize])>,
) {
    for (lgid, (v, ok)) in src_vals.into_iter().zip(src_valid).enumerate() {
        if ok == 0 { continue; }
        let g = mapped_group(id_map, lgid);
        let src_row = f64_tie.as_ref().map_or(usize::MAX, |(_, sr)| sr[lgid]);
        let kept_row = f64_tie.as_ref().map_or(usize::MAX, |(dst_rows, _)| dst_rows[g]);
        let order = (valid[g] != 0).then(|| scalar_order::floats(v.to_bits(), values[g].to_bits()));
        if wins(order, src_row, kept_row, is_min) {
            values[g] = v;
            valid[g] = 1;
            if let Some((dst_rows, _)) = &mut f64_tie { dst_rows[g] = src_row; }
        }
    }
}

#[allow(clippy::indexing_slicing, reason = "`id_map` names a group for each group of `other`, below `dst_groups`, to which the states were sized.")]
fn merge_utf8_extremum(values: &mut [Option<String>], string_bytes: &mut usize, src_vals: Vec<Option<String>>, id_map: Option<&[u32]>, is_min: bool) -> bool {
    let mut byte_delta = 0isize;
    for (lgid, candidate) in src_vals.into_iter().enumerate() {
        let Some(cand) = candidate else { continue; };
        let g = mapped_group(id_map, lgid);
        if beats_text(&cand, values[g].as_deref(), is_min) { byte_delta += replace_text(&mut values[g], cand); }
    }
    if byte_delta != 0 { *string_bytes = (*string_bytes as isize + byte_delta) as usize; }
    byte_delta != 0
}

fn emit_boolean(
    values: Vec<Option<bool>>, field: &PlanField, mut charge: Arc<MemoryReservation>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let masks = if values.contains(&None) { 2 } else { 1 };
    super::sole(&mut charge)?.extend(masks * PredicateSelection::bitmap_bound(values.len()))?;
    flat_result(BooleanArray::from(values), field, charge)
}

fn emit_float(
    cells: impl ExactSizeIterator<Item = Result<Option<f64>>>,
    field: &PlanField,
    memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let bytes = vectorized_agg_step::flat_plus_extra_bytes(cells.len(), size_of::<f64>(), PredicateSelection::bitmap_bound(cells.len()))
        .ok_or_else(agg_size_error)?;
    let charge = memory.reserve(bytes)?;
    let mut values = Vec::with_capacity(cells.len());
    let mut valid = NullBufferBuilder::new(cells.len());
    for cell in cells {
        let cell = cell?;
        valid.append(cell.is_some());
        values.push(cell.unwrap_or_default());
    }
    primitive_result::<Float64Type>(values, valid.finish(), field, charge)
}

/// Arrow takes ownership of the numeric vector and its existing reservation.
fn primitive_result<T: ArrowPrimitiveType>(
    values: Vec<T::Native>, nulls: Option<NullBuffer>, field: &PlanField, charge: Arc<MemoryReservation>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    flat_result(PrimitiveArray::<T>::new(ScalarBuffer::from(values), nulls), field, charge)
}

fn flat_result(
    array: impl Array + 'static, field: &PlanField, mut charge: Arc<MemoryReservation>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let logical = if array.nulls().is_some() { field.data_type.clone().maybe() } else { field.data_type.clone() };
    let arrow_field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
    let array: ArrayRef = Arc::new(array);
    super::sole(&mut charge)?.settle_to(vectorized_agg_step::primitive_charge(array.get_array_memory_size()))?;
    Ok((Column::Arrow { array, field: arrow_field, logical: Some(logical) }, charge))
}

/// The column of one text for each group, or of nulls when no group has one.
fn emit_text(values: &[Option<String>], total_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    let present = values.iter().flatten().count();
    let logical = match vectorized_agg_step::text_emit_nullability(present, values.len()) {
        TextNullability::AllNull => LogicalType::Null,
        TextNullability::Nullable => LogicalType::Scalar(ScalarType::Utf8).maybe(),
        TextNullability::NonNull => LogicalType::Scalar(ScalarType::Utf8),
    };
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    if present == 0 {
        let charge = memory.reserve(256)?;
        return Ok((Column::Arrow { array: Arc::new(NullArray::new(values.len())), field, logical: Some(logical) }, charge));
    }
    if !vectorized_agg_step::text_emit_total_valid(total_bytes) {
        return Err(agg_size_error());
    }
    let charge = memory.reserve(vectorized_agg_step::text_emit_charge_bytes(total_bytes, values.len(), size_of::<i32>()))?;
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
    nulls: Option<ArrowWindow<&NullBuffer>>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
) -> Result<usize> {
    let mut added_bytes = 0usize;
    for_each_kept(values.len(), nulls, mapping, filter, work, |row, group| {
        let sum = &mut sums[group];
        let before = sum.retained_bytes();
        sum.add_float(values[row], 1);
        added_bytes = added_bytes.saturating_add(vectorized_agg_step::fraction_growth(before, sum.retained_bytes()));
    })?;
    Ok(added_bytes)
}

// ============================================================================
// Tight primitive-slice accumulation loops
// ============================================================================

fn storage_mismatch() -> Anomaly { super::broken("An accumulator and its input have different storage") }

fn overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

/// Intersect three independently sliced bitmaps.
/// Each nonempty global word contributes its conjunction or disjunction.
/// Grouped words scatter only their present lanes.
fn accumulate_boolean(
    out: &mut [Option<bool>], array: ArrowWindow<&BooleanArray>, mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>, every: bool, work: &impl BatchWork,
) -> Result<()> {
    let len = array.len();
    if let Some(filter) = filter {
        filter.validate_len(len)?;
        if filter.is_empty() { return work.check_cancelled(); }
    }
    let selection = filter.filter(|mask| !mask.is_all()).map(|mask| mask.mask().values().bit_chunks());
    let validity = present_nulls(array.nulls()).map(|nulls| nulls.inner().bit_chunks());
    let values = array.values().bit_chunks();
    let mut selected = selection.as_ref().map(|bits| bits.iter_padded());
    let mut valid = validity.as_ref().map(|bits| bits.iter_padded());
    for (index, word) in values.iter_padded().take(len.div_ceil(64)).enumerate() {
        let start = index * 64;
        work.check_cancelled_at(start)?;
        let mut present = u64::MAX >> (64 - (len - start).min(64));
        if let Some(bits) = &mut selected { present &= bits.next().ok_or_else(storage_mismatch)?; }
        if let Some(bits) = &mut valid { present &= bits.next().ok_or_else(storage_mismatch)?; }
        if present == 0 { continue; }
        match mapping {
            GroupMapping::Global(_) => {
                let slot = state_at(out, 0)?;
                let value = if every { word & present == present } else { word & present != 0 };
                *slot = Some(junction::joins(*slot, value, every));
                if *slot == Some(!every) { break; }
            }
            GroupMapping::Grouped(groups) => {
                while let Some(rest) = vectorized_agg_step::mask_remainder(present) {
                    let lane = present.trailing_zeros();
                    let group = *groups.get(start + lane as usize).ok_or_else(storage_mismatch)?;
                    let slot = state_at(out, group as usize)?;
                    *slot = Some(junction::joins(*slot, word & (1u64 << lane) != 0, every));
                    present = rest;
                }
            }
        }
    }
    Ok(())
}

/// Adds each selected non-null value exactly and counts it.
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
fn accumulate_integer_sum(
    sums: &mut [i128],
    counts: &mut [i64],
    values: &[i64],
    nulls: Option<ArrowWindow<&NullBuffer>>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    work: &impl BatchWork,
) -> Result<()> {
    if let GroupMapping::Global(_) = mapping {
        let (mut sum, mut count) = (sums[0], counts[0]);
        if filter.is_none() && present_nulls(nulls).is_none() {
            for chunk in values.chunks(1024) {
                work.check_cancelled()?;
                let subtotal = chunk.iter().copied().map(i128::from).sum::<i128>();
                sum = sum.wrapping_add(subtotal);
                count += chunk.len() as i64;
            }
        } else {
            for_each_kept(values.len(), nulls, mapping, filter, work, |row, _| {
                sum = sum.wrapping_add(i128::from(values[row]));
                count += 1;
            })?;
        }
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
    nulls: Option<ArrowWindow<&NullBuffer>>,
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

fn copy_winning_text(kept: &mut Option<String>, text: &str) -> isize {
    if let Some(previous) = kept && previous.len() == text.len() {
        previous.clear();
        previous.push_str(text);
        return 0;
    }
    replace_text(kept, text.to_owned())
}

fn beats_text(text: &str, kept: Option<&str>, is_min: bool) -> bool {
    extremum::replaces(kept.map(|kept| Order::from(lex_native::compare(text.as_bytes(), kept.as_bytes()))), is_min)
}

/// Returns net delta in retained string bytes across all groups. Each row is decided by `extremum::replaces` over the
/// byte order of the text, as `accumulate_extremum` decides numbers.
#[allow(clippy::indexing_slicing, reason = "A row is below the page length, and a group is below the count its states were sized to.")]
fn accumulate_extremum_utf8(
    out: &mut [Option<String>],
    arr: ArrowWindow<&StringArray>,
    mapping: GroupMapping<'_>,
    filter: Option<&PredicateSelection>,
    is_min: bool,
    work: &impl BatchWork,
) -> Result<isize> {
    if let GroupMapping::Global(_) = mapping {
        // The winner stays borrowed over the batch, so a batch copies at most one text.
        let mut winner: Option<&str> = None;
        for_each_kept(arr.len(), arr.nulls(), mapping, filter, work, |row, _| {
            let text = arr.value(row);
            if beats_text(text, winner.or(out[0].as_deref()), is_min) { winner = Some(text); }
        })?;
        return Ok(winner.map_or(0, |text| copy_winning_text(&mut out[0], text)));
    }

    // Keep candidates borrowed until the page ends. For sparse pages avoid initializing
    // more entries than there are contributors, especially as the group table grows.
    let mut byte_delta = 0isize;
    let mut inline: [Option<&str>; 32] = [None; 32];
    let _charge;
    let mut heap;
    let winners = if out.len() <= inline.len() {
        &mut inline[..out.len()]
    } else if out.len() <= filter.map_or(arr.len(), PredicateSelection::count)
        && let Some(scratch) = vectorized_agg_step::flat_pair_bytes(out.len(), size_of::<Option<&str>>())
            .and_then(|bytes| work.memory().try_reserve(bytes))
    {
        _charge = scratch;
        heap = vec![None; out.len()];
        heap.as_mut_slice()
    } else {
        for_each_kept(arr.len(), arr.nulls(), mapping, filter, work, |row, group| {
            let text = arr.value(row);
            if beats_text(text, out[group].as_deref(), is_min) { byte_delta += copy_winning_text(&mut out[group], text); }
        })?;
        return Ok(byte_delta);
    };
    for_each_kept(arr.len(), arr.nulls(), mapping, filter, work, |row, group| {
        let text = arr.value(row);
        if beats_text(text, winners[group].or(out[group].as_deref()), is_min) { winners[group] = Some(text); }
    })?;
    for (group, (slot, &winner)) in out.iter_mut().zip(winners.iter()).enumerate() {
        work.check_cancelled_at(group)?;
        if let Some(text) = winner { byte_delta += copy_winning_text(slot, text); }
    }
    Ok(byte_delta)
}

// ============================================================================
// Part 3: Morsel-Driven Parallel Global & Two-Phase GROUP BY Orchestration
// ============================================================================

/// One aggregate of a parallel pass: its states, and what it reads of a batch. The workers and the merge read the same one, so
/// a worker cannot compute from the argument or the FILTER of another aggregate.
pub(crate) struct ParallelAggTarget<'a> {
    pub(crate) state: TargetState<'a>,
    pub(crate) argument: Option<usize>,
    pub(crate) filter: Option<&'a rtdb_eval::Program>,
}

pub(crate) enum TargetState<'a> {
    Counts { counts: &'a mut GroupStates<i64>, all: bool },
    Vectorized(&'a mut VectorizedAccumulator),
}

impl ParallelAggTarget<'_> {
    /// Whether the workers can take the batch. A FILTER that draws stays with the serial pass: the workers may leave the batch
    /// to that pass, which would draw again.
    fn suits_workers(&self, batch: &ColumnBatch) -> bool {
        !self.filter.is_some_and(rtdb_eval::Program::draws) && match &self.state {
            TargetState::Counts { all, .. } => can_accumulate_counts(batch, *all, self.argument),
            TargetState::Vectorized(acc) => acc.can_accumulate(batch, self.argument),
        }
    }

    /// The empty states of one worker.
    fn worker_state(&self, memory: &Arc<MemoryBudget>) -> Result<WorkerAggState> {
        Ok(match &self.state {
            TargetState::Counts { .. } => WorkerAggState::Counts { values: PaidVec::new(memory) },
            TargetState::Vectorized(acc) => WorkerAggState::Vectorized {
                acc: acc.new_empty_like()?,
                f64_best_rows: acc.is_f64_extremum().then(|| PaidVec::new(memory)),
            },
        })
    }

    fn is_f64_extremum(&self) -> bool { matches!(&self.state, TargetState::Vectorized(acc) if acc.is_f64_extremum()) }

    /// The row of each group's answer, for a MIN or MAX whose ties the earlier row wins. An answer of an earlier batch stands
    /// at row 0, and no row of this batch comes before it.
    fn answer_rows(&self, groups: usize) -> Option<Vec<usize>> {
        let TargetState::Vectorized(acc) = &self.state else { return None };
        if !acc.is_f64_extremum() { return None; }
        let mut rows = vec![usize::MAX; groups];
        if let AccStorage::F64 { valid, .. } = &acc.storage {
            for (row, &ok) in rows.iter_mut().zip(valid) {
                *row = vectorized_agg_step::f64_answer_row(ok != 0);
            }
        }
        Some(rows)
    }

    fn ensure(&mut self, groups: usize) -> Result<()> {
        match &mut self.state {
            TargetState::Counts { counts, .. } => counts.ensure(groups),
            TargetState::Vectorized(acc) => acc.ensure(groups),
        }
    }

    /// Adds what a worker computed. `id_map` has the group here of each group of the worker, and without one they are the same.
    fn merge(&mut self, worker: WorkerAggState, id_map: Option<&[u32]>, groups: usize, rows: Option<&mut Vec<usize>>) -> Result<()> {
        match (&mut self.state, worker) {
            (TargetState::Counts { counts, .. }, WorkerAggState::Counts { values }) => {
                for (local, &more) in values.iter().enumerate() {
                    let group = id_map.map_or(Some(local), |map| map.get(local).map(|&group| group as usize))
                        .ok_or_else(|| super::broken("A worker group has no merged group"))?;
                    let count = super::grouped::state_at(&mut counts.values, group)?;
                    *count = count.wrapping_add(more);
                }
                Ok(())
            }
            (TargetState::Vectorized(acc), WorkerAggState::Vectorized { acc: worker, f64_best_rows }) => {
                let tie = rows.zip(f64_best_rows.as_deref()).map(|(rows, worker)| (rows.as_mut_slice(), worker));
                acc.merge_from(worker, id_map, groups, tie)
            }
            _ => Err(storage_mismatch()),
        }
    }
}

enum WorkerAggState {
    Counts {
        values: PaidVec<i64>,
    },
    Vectorized {
        acc: VectorizedAccumulator,
        f64_best_rows: Option<PaidVec<usize>>,
    },
}

impl WorkerAggState {
    /// Adds the rows of the slice, whose first row is row `first_row` of the batch. `false` where the serial pass must take the
    /// batch.
    fn accumulate<'a, W: AggregateWork>(
        &mut self,
        target: &ParallelAggTarget<'a>,
        mapping: GroupMapping<'_>,
        groups: usize,
        first_row: usize,
        filters: &mut PageFilters<'a, W>,
        work: &impl BatchWork,
    ) -> Result<bool> {
        match self {
            Self::Counts { values } => values.fill_to(groups, 0)?,
            Self::Vectorized { acc, .. } => acc.ensure(groups)?,
        }
        let view = filters.batch();
        let selection = filters.select(target.filter)?;
        match (self, &target.state) {
            (Self::Counts { values }, TargetState::Counts { all, .. }) =>
                try_accumulate_counts(values, view, mapping, *all, target.argument, selection, work),
            (Self::Vectorized { acc, f64_best_rows }, TargetState::Vectorized(_)) => {
                let winners = f64_best_rows.as_mut().map(|rows| (rows, first_row));
                acc.try_accumulate_placed(view, target.argument, mapping, selection, groups, winners, work)
            }
            _ => Err(storage_mismatch()),
        }
    }
}

/// The states of the workers, or `None` where the serial pass takes the batch.
/// Workers hold states that the serial pass does not build, so it alone decides whether the memory is enough.
fn worker_states<T>(outcome: Result<MorselOutcome<T>>) -> Result<Option<T>> {
    match outcome {
        Ok(MorselOutcome::Done(states)) => Ok(Some(states)),
        Ok(MorselOutcome::Fallback) => Ok(None),
        Err(error) if error.is_memory_exhausted() => Ok(None),
        Err(error) => Err(error),
    }
}

fn run_global_morsel<W: AggregateWork>(
    worker_aggs: &mut [WorkerAggState],
    shared: &[ParallelAggTarget<'_>],
    batch: &ColumnBatch,
    range: std::ops::Range<usize>,
    execution: &W,
    work: &impl BatchWork,
) -> Result<MorselOutcome<()>> {
    let Some(view) = slice_arrow_batch_readonly(batch, range.clone(), execution.memory())? else {
        return Ok(MorselOutcome::Fallback);
    };
    let mapping = GroupMapping::Global(view.len);
    let mut filters = PageFilters::new(&view, execution);
    for (agg, target) in worker_aggs.iter_mut().zip(shared) {
        if !agg.accumulate(target, mapping, 1, range.start, &mut filters, work)? {
            return Ok(MorselOutcome::Fallback);
        }
    }
    Ok(MorselOutcome::Done(()))
}

fn merge_global_workers(targets: &mut [ParallelAggTarget<'_>], workers: Vec<Vec<WorkerAggState>>) -> Result<()> {
    let mut answer_rows: Vec<_> = targets.iter().map(|target| target.answer_rows(1)).collect();
    for target in targets.iter_mut() { target.ensure(1)?; }
    for worker_aggs in workers {
        for ((target, agg), rows) in targets.iter_mut().zip(worker_aggs).zip(&mut answer_rows) {
            target.merge(agg, None, 1, rows.as_mut())?;
        }
    }
    Ok(())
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
    let eligible = vectorized_agg_step::global_parallel_eligible(
        !targets.is_empty(),
        config.should_parallelize(batch.len),
        batch.columns.iter().all(|c| matches!(c, Column::Arrow { .. })),
        targets.iter().all(|target| target.suits_workers(batch)),
    );
    if !eligible { return Ok(false); }
    let shared: &[ParallelAggTarget<'_>] = targets;
    let memory = execution.memory();
    let ranges = config.balanced_morsel_ranges(batch.len, 2, 1);
    let outcome = run_morsel_workers(
        execution.workers(), config, &ranges, || execution.check_cancelled(),
        |_| -> Result<MorselOutcome<Vec<WorkerAggState>>> {
            Ok(MorselOutcome::Done(shared.iter().map(|target| target.worker_state(memory)).collect::<Result<_>>()?))
        },
        |worker_aggs, _, range, aborted| {
            let work = ScopedMorselWork::new(execution, aborted);
            run_global_morsel(worker_aggs, shared, batch, range.clone(), execution, &work)
        },
    );
    let Some(workers) = worker_states(outcome)? else { return Ok(false); };
    merge_global_workers(targets, workers)?;
    Ok(true)
}

struct WorkerGroupState {
    table: GroupTable,
    first_row: PaidVec<usize>,
    aggs: Vec<WorkerAggState>,
    mapping: Vec<i32>,
    _mapping_res: Arc<MemoryReservation>,
}

fn init_worker_group_state(
    global_table: &GroupTable,
    shared: &[ParallelAggTarget<'_>],
    morsel_cap: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<MorselOutcome<WorkerGroupState>> {
    let Some(table) = global_table.new_empty_like() else { return Ok(MorselOutcome::Fallback); };
    let mapping_res = memory.reserve(morsel_cap.saturating_mul(size_of::<i32>()))?;
    let aggs = shared.iter().map(|target| target.worker_state(memory)).collect::<Result<_>>()?;
    Ok(MorselOutcome::Done(WorkerGroupState {
        table, first_row: PaidVec::new(memory), aggs,
        mapping: Vec::with_capacity(morsel_cap), _mapping_res: mapping_res,
    }))
}

#[allow(clippy::too_many_arguments)]
fn run_grouped_morsel<W: AggregateWork>(
    state: &mut WorkerGroupState,
    batch: &ColumnBatch,
    group_positions: &[usize],
    shared: &[ParallelAggTarget<'_>],
    range: std::ops::Range<usize>,
    per_worker_spill_cap: Option<usize>,
    execution: &W,
    work: &impl BatchWork,
) -> Result<MorselOutcome<()>> {
    let Some(view) = slice_arrow_batch_readonly(batch, range.clone(), execution.memory())? else {
        return Ok(MorselOutcome::Fallback);
    };
    state.mapping.clear();
    let row_offset = range.start;
    let admitted = state.table.try_admit_batch(&view, group_positions, work, |row, lgid, is_new| {
        if is_new {
            if !vectorized_agg_step::worker_group_id_sequential(lgid, state.first_row.len()) {
                return Err(super::broken("A new group has the number of another"));
            }
            state.first_row.push(row_offset + row)?;
        }
        state.mapping.push(lgid as i32);
        Ok(true)
    })?;
    if !admitted || per_worker_spill_cap.is_some_and(|cap| state.table.retained_bytes() > cap) {
        return Ok(MorselOutcome::Fallback);
    }
    accumulate_worker_group_aggs(state, &view, shared, row_offset, execution, work)
}

fn accumulate_worker_group_aggs<W: AggregateWork>(
    state: &mut WorkerGroupState,
    view: &ColumnBatch,
    shared: &[ParallelAggTarget<'_>],
    row_offset: usize,
    execution: &W,
    work: &impl BatchWork,
) -> Result<MorselOutcome<()>> {
    let local_groups = state.table.len();
    let mapping = GroupMapping::Grouped(&state.mapping);
    let mut filters = PageFilters::new(view, execution);
    for (agg, target) in state.aggs.iter_mut().zip(shared) {
        if !agg.accumulate(target, mapping, local_groups, row_offset, &mut filters, work)? {
            return Ok(MorselOutcome::Fallback);
        }
    }
    Ok(MorselOutcome::Done(()))
}

fn build_merged_id_maps<W: AggregateWork>(
    workers: &[WorkerGroupState],
    global_table: &mut GroupTable,
    execution: &W,
) -> Result<Vec<Vec<u32>>> {
    let mut id_maps: Vec<Vec<u32>> = workers.iter().map(|w| Vec::with_capacity(w.table.len())).collect();
    let mut merge = Merge::new();
    for worker in workers { merge.add(&worker.first_row); }
    let mut merged_count = 0usize;
    loop {
        execution.check_cancelled_at(merged_count)?;
        let (next, group) = match merge.next() {
            Step::Group { worker, group } => (worker, group),
            Step::Done => break,
            Step::Late => return Err(super::broken("The first rows of a worker's groups do not rise")),
        };
        let (Some(worker), Some(id_map)) = (workers.get(next), id_maps.get_mut(next)) else {
            return Err(super::broken("A merge of groups named a worker that there is not"));
        };
        id_map.push(global_table.insert_from_table(&worker.table, group)? as u32);
        merged_count += 1;
    }
    global_table.sync_reservation()?;
    Ok(id_maps)
}

fn merge_grouped_workers<W: AggregateWork>(
    workers: Vec<WorkerGroupState>,
    global_table: &mut GroupTable,
    targets: &mut [ParallelAggTarget<'_>],
    execution: &W,
) -> Result<bool> {
    let total_local_groups: usize = workers.iter().map(|w| w.table.len()).sum();
    let extrema = targets.iter().filter(|target| target.is_f64_extremum()).count();
    let merge_bytes = vectorized_agg_step::merge_reservation_bytes(
        total_local_groups, workers.len(), global_table.len(), extrema,
        size_of::<u32>(), size_of::<Vec<u32>>() + size_of::<super::group_order::Head<'_>>(), size_of::<usize>(),
    );
    let Some(_merge) = execution.memory().try_reserve(merge_bytes) else { return Ok(false); };
    let id_maps = build_merged_id_maps(&workers, global_table, execution)?;
    let total_groups = global_table.len();
    let mut answer_rows: Vec<_> = targets.iter().map(|target| target.answer_rows(total_groups)).collect();
    for target in targets.iter_mut() { target.ensure(total_groups)?; }
    for (worker, id_map) in workers.into_iter().zip(&id_maps) {
        for ((target, agg), rows) in targets.iter_mut().zip(worker.aggs).zip(&mut answer_rows) {
            target.merge(agg, Some(id_map), total_groups, rows.as_mut())?;
        }
    }
    Ok(true)
}

fn max_morsel_cap(ranges: &[std::ops::Range<usize>]) -> usize {
    ranges.iter().map(|r| r.len()).max().unwrap_or(1)
}

fn grouped_workers_exceed_spill(
    workers: &[WorkerGroupState], num_aggs: usize, key_cols: usize, spill_allowance: Option<usize>,
) -> bool {
    let Some(allow) = spill_allowance else { return false };
    let total_local_groups: usize = workers.iter().map(|w| w.table.len()).sum();
    let keys = workers.iter().map(|worker| worker.table.retained_bytes()).fold(0, usize::saturating_add);
    vectorized_agg_step::grouped_spill_exceeds_allowance(total_local_groups, num_aggs, key_cols, keys, allow)
}

fn can_run_grouped_parallel(
    batch: &ColumnBatch, group_positions: &[usize], global_table: &GroupTable,
    targets: &[ParallelAggTarget<'_>], spill_allowance: Option<usize>, config: MorselConfig,
) -> bool {
    vectorized_agg_step::grouped_parallel_eligible(
        config.should_parallelize(batch.len),
        spill_allowance,
        batch.columns.iter().all(|c| matches!(c, Column::Arrow { .. })),
        global_table.can_bind_arrow_batch(batch, group_positions),
        targets.iter().all(|target| target.suits_workers(batch)),
    )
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
/// Returns `Ok(false)` with nothing changed where the workers or the merge maps do not fit into the memory,
/// or where the new groups may exceed `spill_allowance`. The caller then runs the serial path, which can spill.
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
    if !can_run_grouped_parallel(batch, group_positions, global_table, targets, spill_allowance, config) {
        return Ok(false);
    }
    let shared: &[ParallelAggTarget<'_>] = targets;
    let memory = execution.memory();
    let ranges = config.balanced_morsel_ranges(batch.len, 2, 1);
    let morsel_cap = max_morsel_cap(&ranges);
    let per_worker_spill_cap = vectorized_agg_step::per_worker_spill_cap(spill_allowance);
    let outcome = run_morsel_workers(
        execution.workers(), config, &ranges, || execution.check_cancelled(),
        |_| init_worker_group_state(global_table, shared, morsel_cap, memory),
        |state, _, range, aborted| {
            let work = ScopedMorselWork::new(execution, aborted);
            run_grouped_morsel(state, batch, group_positions, shared, range.clone(), per_worker_spill_cap, execution, &work)
        },
    );
    let Some(workers) = worker_states(outcome)? else { return Ok(false); };
    if workers.is_empty() { return Ok(true); }
    if grouped_workers_exceed_spill(&workers, targets.len(), group_positions.len(), spill_allowance) {
        return Ok(false);
    }
    merge_grouped_workers(workers, global_table, targets, execution)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operators::aggregate::fixtures::{TestExecution, TestOptions};
    use arrow_array::cast::AsArray;
    use rtdb_plan::{BinaryOp, Expr, ScalarId, Schema};

    fn answer(ty: ScalarType) -> PlanField {
        PlanField {
            id: rtdb_plan::ColumnId(0), name: "answer".into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type: LogicalType::Scalar(ty),
        }
    }

    #[test]
    fn boolean_reductions_align_sliced_masks_and_ignore_padding_and_absent_lanes() {
        use arrow_buffer::BooleanBuffer;
        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        let memory = exec.memory();
        let before = memory.used_bytes();
        for len in [0usize, 1, 63, 64, 65, 127, 131, 1025] {
            let groups: Vec<i32> = (0..len).map(|i| (i % 5) as i32).collect();
            let filter = PredicateSelection::settled(
                BooleanBuffer::from_iter((0..len + 3).map(|i| i % 4 == 2)).slice(3, len),
                memory.reserve(4096).unwrap(),
            ).unwrap();
            let nulls = NullBuffer::new(BooleanBuffer::from_iter((0..len + 7).map(|i| i % 5 != 3)).slice(7, len));
            for constant in [Some(true), Some(false), None] {
                let values = BooleanBuffer::from_iter((0..len + 11).map(|i| constant.unwrap_or(i % 3 == 0))).slice(11, len);
                for validity in [None, Some(nulls.clone())] {
                    let array = BooleanArray::new(values.clone(), validity);
                    for mask in [None, Some(&filter)] {
                        for every in [true, false] {
                            for (mapping, count) in [(GroupMapping::Global(len), 1), (GroupMapping::Grouped(&groups), 6)] {
                                let mut actual = vec![None; count];
                                let mut expected = vec![None; count];
                                for (row, group) in mapping.iter().enumerate() {
                                    if array.is_null(row) || mask.is_some_and(|m| !m.contains(row)) { continue; }
                                    let old = expected[group].unwrap_or(every);
                                    expected[group] = Some(if every { old && array.value(row) } else { old || array.value(row) });
                                }
                                let held = memory.reserve(memory.available_bytes()).unwrap();
                                accumulate_boolean(&mut actual, ArrowWindow::all(&array), mapping, mask, every, &exec).unwrap();
                                drop(held);
                                assert_eq!(actual, expected, "len={len}, every={every}, groups={count}");
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(memory.used_bytes(), before);
    }

    #[test]
    fn boolean_partials_merge_by_group_and_demote_without_changing_empty_groups() {
        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        let memory = exec.memory();
        let before = memory.used_bytes();
        for kind in [VectorizedKind::Every, VectorizedKind::Any] {
            let every = kind == VectorizedKind::Every;
            let merged = || {
                let make = |cells: &[Option<bool>]| {
                    let mut acc = VectorizedAccumulator::empty(kind, memory).unwrap();
                    acc.ensure(cells.len()).unwrap();
                    let AccStorage::Boolean(values) = &mut acc.storage else { panic!() };
                    values.copy_from_slice(cells);
                    acc
                };
                let mut dst = make(&[Some(every), None, Some(!every)]);
                let src = make(&[Some(every), Some(!every), None, Some(every)]);
                dst.merge_from(src, Some(&[1, 0, 3, 2]), 4, None).unwrap();
                dst
            };
            let expected = [Some(!every), Some(every), Some(!every), None];
            let (col, owner) = merged().finish(4, &answer(ScalarType::Bool), &exec).unwrap();
            let Column::Arrow { array, field, .. } = col else { panic!() };
            assert!(field.is_nullable());
            assert_eq!(field.data_type(), &DataType::Boolean);
            assert!(array.as_boolean().iter().eq(expected));
            drop((array, owner));
            let mut acc = merged();
            let wrong = ColumnBatch::from_rows(&[vec![Value::I64(1)]], memory).unwrap();
            assert!(!acc.try_accumulate(&wrong, Some(0), GroupMapping::Global(1), None, 4, &exec).unwrap());
            let states = acc.into_scalar_groups().unwrap();
            assert!(states.values.iter().map(|state| match &state.accumulator {
                ScalarState::Empty => None,
                ScalarState::Boolean(value) => Some(*value),
                _ => panic!(),
            }).eq(expected));
        }
        assert_eq!(memory.used_bytes(), before);
    }

    #[test]
    fn selected_aggregates_read_only_the_window_and_intersect_its_validity_with_the_filter() {
        use arrow_array::{Float64Array, Int64Array};
        use rtdb_columnar::{SelectedColumn, SelectedRows};
        use VectorizedKind::*;

        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        let memory = exec.memory();
        let before = memory.used_bytes();
        let len = 131;
        let mask = arrow_buffer::BooleanBuffer::from_iter((0..160).map(|row| row % 7 != 5)).slice(3, len);
        let filter = PredicateSelection::settled(mask, memory.reserve(4096).unwrap()).unwrap();
        let groups = (0..len).map(|row| (row % 5) as i32).collect::<Vec<_>>();
        let ints: ArrayRef = Arc::new(Int64Array::from_iter((0_i64..160).map(|i| (i % 5 != 2).then_some(i - 93))));
        let floats: ArrayRef = Arc::new(Float64Array::from_iter((0..160).map(|i| (i % 3 != 1).then_some(i as f64 * 0.125))));
        let texts: ArrayRef = Arc::new(StringArray::from_iter((0..160).map(|i| (i % 4 != 0).then(|| format!("é/{i:03}")))));
        let flags: ArrayRef = Arc::new(BooleanArray::from_iter((0..160).map(|i| (i % 5 != 2).then_some(i % 2 == 0))));
        for (kind, input, output, source) in [
            (SumI64, ScalarType::I64, ScalarType::I64, ints.clone()),
            (AvgI64, ScalarType::I64, ScalarType::F64, ints.clone()),
            (MinI64, ScalarType::I64, ScalarType::I64, ints),
            (AvgF64, ScalarType::F64, ScalarType::F64, floats.clone()),
            (MaxF64, ScalarType::F64, ScalarType::F64, floats),
            (MinUtf8, ScalarType::Utf8, ScalarType::Utf8, texts.clone()),
            (MaxUtf8, ScalarType::Utf8, ScalarType::Utf8, texts),
            (Every, ScalarType::Bool, ScalarType::Bool, flags.clone()),
            (Any, ScalarType::Bool, ScalarType::Bool, flags),
        ] {
            let logical = LogicalType::Scalar(input).maybe();
            let field = Arc::new(rtdb_columnar::to_field("v", &logical).unwrap());
            let direct = Column::Arrow { array: source.slice(17, len), field: field.clone(), logical: Some(logical.clone()) };
            let selected = Column::Selected(SelectedColumn {
                sources: Arc::new(vec![Some((source.slice(6, 150), field, Some(logical), None))]),
                cells: SelectedRows::Span(11..11 + len),
            });
            let page = |col| ColumnBatch::settled(vec![col], len, memory.reserve(8192).unwrap()).unwrap();
            let (direct, selected) = (page(direct), page(selected));
            for predicate in [None, Some(&filter)] {
                let mut counts = [0];
                assert!(can_accumulate_counts(&selected, false, Some(0)));
                assert!(try_accumulate_counts(&mut counts, &selected, GroupMapping::Global(len), false, Some(0), predicate, &exec).unwrap());
                let kept = (0..len).filter(|&i| source.is_valid(i + 17) && predicate.is_none_or(|m| m.contains(i)));
                assert_eq!(counts[0], kept.count() as i64);
                for (mapping, n) in [(GroupMapping::Global(len), 1), (GroupMapping::Grouped(&groups), 5)] {
                    let run = |batch: &ColumnBatch| {
                        let mut acc = VectorizedAccumulator::empty(kind, memory).unwrap();
                        assert!(acc.can_accumulate(batch, Some(0)));
                        assert!(acc.try_accumulate(batch, Some(0), mapping, predicate, n, &exec).unwrap());
                        let (col, _owner) = acc.finish(n, &answer(output.clone()), &exec).unwrap();
                        (0..n).map(|i| col.value(i).unwrap()).collect::<Vec<_>>()
                    };
                    assert_eq!(run(&selected), run(&direct));
                }
            }
        }
        drop(filter);
        assert_eq!(memory.used_bytes(), before);
    }

    #[test]
    fn text_extrema_borrow_page_winners_and_preserve_filtered_groups_and_byte_counts() {
        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        let memory = exec.memory();
        let baseline = memory.used_bytes();
        for groups in [1, 5, 32, 33, 99, 500] {
            for minimum in [true, false] {
                let mut out = vec![None; groups];
                let mut bytes = 0;
                let mut expected = vec![None::<String>; groups];
                for pass in 0..3 {
                    let cells = (0..221).map(|row| {
                        (row % 13 != 5).then(|| format!("é/{pass}/{row:03}/{}", "x".repeat(row % 7)))
                    }).collect::<Vec<_>>();
                    let array = StringArray::from_iter(cells.iter().map(Option::as_deref));
                    let filter = PredicateSelection::from_bits((0..221).map(|row| row % 5 != 3), memory).unwrap();
                    let ordinals = (0..221).map(|row| (row % groups) as i32).collect::<Vec<_>>();
                    let mapping = if groups == 1 { GroupMapping::Global(array.len()) } else { GroupMapping::Grouped(&ordinals) };
                    let held = (pass == 2).then(|| memory.reserve(memory.available_bytes()).unwrap());
                    let before = memory.used_bytes();
                    let window = ArrowWindow::all(&array as &dyn Array);
                    let changed = accumulate_utf8_storage(&mut out, &mut bytes, window, mapping, Some(&filter), minimum, &exec).unwrap();
                    assert_eq!(memory.used_bytes(), before);
                    drop(held);
                    for (row, text) in cells.iter().enumerate() {
                        if row % 5 == 3 { continue; }
                        let Some(text) = text else { continue; };
                        let slot = &mut expected[row % groups];
                        if slot.as_ref().is_none_or(|old| if minimum { text < old } else { text > old }) {
                            *slot = Some(text.clone());
                        }
                    }
                    assert_eq!(out, expected);
                    assert_eq!(bytes, expected.iter().flatten().map(String::len).sum::<usize>());
                    if pass == 0 { assert!(changed); }
                }
                let (column, charge) = emit_text(&out, bytes, memory).unwrap();
                let Column::Arrow { array, .. } = column else { panic!() };
                assert_eq!(array.as_string::<i32>().iter().collect::<Vec<_>>(), expected.iter().map(Option::as_deref).collect::<Vec<_>>());
                drop((array, charge));
                assert_eq!(memory.used_bytes(), baseline);
            }
        }
        let mut winner = Some(String::from("stale"));
        let ptr = winner.as_ref().unwrap().as_ptr();
        assert_eq!(copy_winning_text(&mut winner, "fresh"), 0);
        assert_eq!(winner.as_deref(), Some("fresh"));
        assert_eq!(winner.as_ref().unwrap().as_ptr(), ptr);
    }

    #[test]
    fn sums_reuse_the_count_allocation_and_narrow_only_contributing_groups() {
        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        let memory = exec.memory();
        let before = memory.used_bytes();
        let mut acc = VectorizedAccumulator::empty(VectorizedKind::SumI64, memory).unwrap();
        acc.ensure(3).unwrap();
        let AccStorage::Linear { sums, counts } = &mut acc.storage else { panic!("integer sum") };
        sums.copy_from_slice(&[0, i128::MAX, i128::from(i64::MIN)]);
        counts.copy_from_slice(&[2, 0, 1]);
        let ptr = counts.as_ptr();
        let charge = Arc::as_ptr(&acc.reservation);
        let field = answer(ScalarType::I64);
        let (column, owner) = acc.finish(3, &field, &exec).unwrap();
        let Column::Arrow { array, field: arrow, .. } = column else { panic!("Arrow sums") };
        let values = array.as_primitive::<Int64Type>();
        assert_eq!(values.values().as_ptr(), ptr);
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some(0), None, Some(i64::MIN)]);
        assert!(arrow.is_nullable());
        assert_eq!(Arc::as_ptr(&owner), charge);
        drop((array, owner));
        let overflowed = emit_integer_sum(vec![i128::from(i64::MAX) + 1], vec![1], &field, memory.reserve(24).unwrap());
        assert_eq!(overflowed.err().unwrap().code, OVERFLOW_ERROR);
        assert_eq!(memory.used_bytes(), before);
    }

    #[test]
    fn numeric_extrema_move_the_value_vector_and_only_pack_validity_when_needed() {
        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        let mut acc = VectorizedAccumulator::empty(VectorizedKind::MaxF64, exec.memory()).unwrap();
        acc.ensure(1024).unwrap();
        let AccStorage::F64 { values, valid } = &mut acc.storage else { panic!("float maximum") };
        values[0] = -0.0;
        valid.fill(1);
        let ptr = values.as_ptr();
        let _hold = exec.memory().reserve(exec.memory().available_bytes()).unwrap();
        let (column, _charge) = acc.finish(1024, &answer(ScalarType::F64), &exec).unwrap();
        let Column::Arrow { array, field, .. } = column else { panic!("Arrow extrema") };
        let values = array.as_primitive::<Float64Type>();
        assert_eq!(values.values().as_ptr(), ptr);
        assert_eq!(values.value(0).to_bits(), (-0.0f64).to_bits());
        assert!(values.nulls().is_none());
        assert!(!field.is_nullable());
    }

    #[test]
    fn grouped_folds_iterate_only_true_present_lanes_in_row_order_across_offsets() {
        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        for len in [0usize, 1, 63, 64, 65, 1024, 2059] {
            let selected = (0..len + 17).map(|i| i < 144 || (i > 512 && i % 7 == 0)).collect::<Vec<_>>();
            let present = (0..len + 17).map(|i| i < 78 || i % 5 != 0).collect::<Vec<_>>();
            let mask = arrow_buffer::BooleanBuffer::from(selected.clone()).slice(11, len);
            let filter = PredicateSelection::settled(mask, exec.memory().reserve(4096).unwrap()).unwrap();
            let valid = NullBuffer::from(present.clone()).slice(3, len);
            let groups = (0..len).map(|row| (row % 13) as i32).collect::<Vec<_>>();
            let mapping = GroupMapping::Grouped(&groups);
            for predicate in [None, Some(&filter)] {
                for nulls in [None, Some(ArrowWindow::mask(&valid))] {
                    let mut actual = Vec::new();
                    for_each_kept(len, nulls, mapping, predicate, &exec, |row, group| actual.push((row, group))).unwrap();
                    let expected = (0..len)
                        .filter(|&row| predicate.is_none() || selected[row + 11])
                        .filter(|&row| nulls.is_none() || present[row + 3])
                        .map(|row| (row, row % 13)).collect::<Vec<_>>();
                    assert_eq!(actual, expected);
                    assert_eq!(global_count_delta(len, predicate, nulls, &exec).unwrap(), expected.len());
                }
            }
        }
    }

    #[test]
    fn unmasked_integer_subtotals_are_wide_until_the_last_group_value() {
        let exec = TestExecution::new(TestOptions::default(), 1 << 20);
        let mut values = vec![i64::MAX; 1025];
        values.extend(std::iter::repeat_n(i64::MIN, 1025));
        let (mut sums, mut counts) = ([75i128], [1i64]);
        accumulate_integer_sum(
            &mut sums, &mut counts, &values, None, GroupMapping::Global(values.len()), None, &exec,
        ).unwrap();
        assert_eq!((sums, counts), ([-950], [2051]));
    }

    /// (Unrun.)
    #[test]
    fn a_filter_that_draws_is_left_to_the_serial_pass() {
        let memory = MemoryBudget::new(1 << 20);
        let batch = ColumnBatch::from_rows(&[vec![Value::I64(1)], vec![Value::I64(2)]], &memory).unwrap();
        let drawn = || Expr::call(ScalarId::GenRandomUuid, vec![]).unwrap();
        let draws = rtdb_eval::Program::bind_builtin(&Expr::binary(BinaryOp::Eq, drawn(), drawn()), &Schema::default()).unwrap();
        let fixed = rtdb_eval::Program::bind_builtin(&Expr::Literal(Value::Bool(true)), &Schema::default()).unwrap();
        for (filter, parallel) in [(None, true), (Some(&fixed), true), (Some(&draws), false)] {
            let mut counts = GroupStates::new(&memory).unwrap();
            let target = ParallelAggTarget { state: TargetState::Counts { counts: &mut counts, all: true }, argument: None, filter };
            assert_eq!(target.suits_workers(&batch), parallel);
        }
    }
}
