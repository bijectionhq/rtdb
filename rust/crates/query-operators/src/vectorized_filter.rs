//! Direct columnar Arrow filter evaluation over `rtdb_eval::Program` trees.
//!
//! Evaluates common SQL predicates (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IS NULL`,
//! `IS NOT NULL`, `IS TRUE`, `IS FALSE`, `IS UNKNOWN`, `AND`, `OR`, `NOT`, `IN`,
//! `NOT IN`) directly on Arrow `ColumnBatch` primitive/byte arrays using 64-bit
//! word-parallel Kleene three-valued logic bitmasks, with zero per-row `Value`
//! boxing. `truth_rows` decides what the words mean; this file binds columns to it. Any unsupported expression, coercion, or column layout returns
//! `Ok(None)` so the caller falls back cleanly to `rtdb_eval::ProgramRun`.
//! A soft miss fills its ordered slot. Only errors may stop the ordered driver
//! before every slot is filled. Collect the entire attempt before publishing.

#![allow(clippy::disallowed_types, reason = "an IN list is a membership test and is never walked")]

use std::collections::HashSet;
use std::hash::Hash;
use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    Array, ArrowPrimitiveType, BinaryArray, BooleanArray, PrimitiveArray, StringArray,
    types::{
        Float64Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    },
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    Column, ColumnBatch, PredicateSelection,
    gather::{GatherCustody, gather_rows},
};
use rtdb_eval::{LoweredNode, ParameterValues, Program, ProgramNode, SelectionNode};
use rtdb_plan::{BinaryOp, UnaryOp};
use {
    rtdb_value::{
        error::Result,
        float_bits,
        scalar_order,
    },
    rtdb_scalar::truth::Definite,
    rtdb_storage_encoding::{
        flat_truth,
        logical::{LogicalType, ScalarType, TimeUnit},
        value::Value,
    },
};

use crate::expression_execution_step;
use crate::expression_execution::{ExpressionExecution, ExpressionInputs};
use crate::morsel::{
    MorselConfig, run_morsels_ordered, slice_arrow_batch_for_filter, slice_arrow_batch_readonly,
};
use crate::reduction::without_nullability;
use crate::flat_scan::{integers_against, integers_beside};
use crate::cell_scan::{cells_where, double_admitted, pairs_where, rows_where};
use crate::truth_rows::{Admits, TruthRows, both, chosen, placed, words_for};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vectorized_filter_step;
use vectorized_filter_step as step;

impl ExpressionExecution {
    pub fn eval_program_selection(
        &self,
        program: &Program,
        batch: &ColumnBatch,
    ) -> Result<PredicateSelection> {
        self.eval_program_selection_with_config(program, batch, self.context.morsel_config())
    }

    pub fn eval_program_selection_with_config(
        &self,
        program: &Program,
        batch: &ColumnBatch,
        config: MorselConfig,
    ) -> Result<PredicateSelection> {
        if let Some(selection) = try_eval_predicate_selection_with_config(
            program, batch, self, config,
        )? {
            return Ok(selection);
        }
        self.eval_program_selection_fallback(program, batch)
    }

    pub fn eval_program_truth(
        &self,
        program: &Program,
        batch: &ColumnBatch,
    ) -> Result<Vec<Option<bool>>> {
        self.eval_program_truth_with_config(program, batch, self.context.morsel_config())
    }

    pub fn eval_program_truth_with_config(
        &self,
        program: &Program,
        batch: &ColumnBatch,
        config: MorselConfig,
    ) -> Result<Vec<Option<bool>>> {
        let vectorized = try_eval_truth_with_config(
            program, batch, self, config,
        )?;
        match expression_execution_step::vector_eval_outcome(vectorized.is_some()) {
            expression_execution_step::VectorEvalOutcome::UseVectorized => {
                if let Some(truth) = vectorized { return Ok(truth); }
                self.eval_program_truth_fallback(program, batch)
            }
            expression_execution_step::VectorEvalOutcome::FallbackRow => {
                self.eval_program_truth_fallback(program, batch)
            }
        }
    }
}

/// Evaluates `program` over `batch` directly on Arrow column arrays using the
/// execution context's [`MorselConfig`], returning a funded [`PredicateSelection`]
/// when the entire predicate is supported.
/// Returns `Ok(None)` to fall back to `rtdb_eval::ProgramRun`.
#[cfg(test)]
pub fn try_eval_predicate_selection(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<PredicateSelection>> {
    try_eval_predicate_selection_with_config(
        program,
        batch,
        execution,
        execution.context.morsel_config(),
    )
}

/// Evaluates `program` over `batch` directly on Arrow column arrays with an
/// explicit [`MorselConfig`].
///
/// Batches smaller than `config.min_parallel_rows` (or when `max_threads <= 1`)
/// stay strictly on the single-threaded fast path with zero thread spawns.
pub fn try_eval_predicate_selection_with_config(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
    config: MorselConfig,
) -> Result<Option<PredicateSelection>> {
    if !admits_morsels(program, batch, execution, config)? {
        return try_eval_predicate_selection_serial(program, batch, execution);
    }

    let memory = execution.context.memory();
    let ranges = config.balanced_morsel_ranges(batch.len, 1, 64);
    let morsels = run_morsels_ordered(
        execution.context.workers(), config,
        &ranges,
        || execution.context.check_cancelled(),
        |_, range, _| {
            let truth = morsel_truth(program, batch, range.clone(), execution)?;
            Ok(truth.map(|FundedTruth { rows, reservation }| (rows.passing(Definite::IsTrue), reservation)))
        },
    )?;

    let Some(morsels) = morsels.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    let Some(reservation) = memory.try_reserve(PredicateSelection::bitmap_bound(batch.len)) else {
        return Ok(None);
    };
    let mut words = vec![0u64; words_for(batch.len)];
    for (range, (part, _charge)) in ranges.iter().zip(morsels) {
        words = placed(words, range.start, &part, range.len());
    }
    let bits = BooleanBuffer::new(Buffer::from_vec(words), 0, batch.len);
    PredicateSelection::settled(bits, reservation).map(Some)
}

/// Whether a batch is wide enough for morsels and its columns have a kernel for all of `program`.
fn admits_morsels(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
    config: MorselConfig,
) -> Result<bool> {
    if !config.should_parallelize(batch.len) {
        return Ok(false);
    }
    execution.context.check_cancelled()?;
    supports_parallel_vectorized_filter(program, batch, execution)
}

/// The truth of `program` over the rows `range` of a batch.
fn morsel_truth(
    program: &Program,
    batch: &ColumnBatch,
    range: Range<usize>,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let Some(view) = slice_arrow_batch_readonly(batch, range, execution.context.memory())? else {
        return Ok(None);
    };
    try_eval_truth_bits(program.root(), &view, execution)
}

fn try_eval_predicate_selection_serial(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<PredicateSelection>> {
    execution.context.check_cancelled()?;
    let Some(FundedTruth { rows, mut reservation }) = try_eval_truth_bits(program.root(), batch, execution)? else {
        return Ok(None);
    };
    let len = rows.len();
    // A row is kept exactly when it passes `IS TRUE`, which also retires the words of known rows.
    let words = rows.passing(Definite::IsTrue);
    // Buffer::from_vec moves the same words. Transfer their existing charge before exposing any selection to the
    // caller.
    let lease = crate::sole(&mut reservation)?;
    let bound = PredicateSelection::bitmap_bound(len);
    if let Err(error) = lease.cover(bound) {
        if error.is_memory_exhausted() {
            return Ok(None);
        }
        return Err(error);
    }
    let bits = BooleanBuffer::new(Buffer::from_vec(words), 0, len);
    PredicateSelection::settled(bits, reservation).map(Some)
}

/// Evaluates `program` over `batch` directly on Arrow column arrays using the
/// execution context's [`MorselConfig`], returning three-valued SQL truth per
/// row when the entire predicate is supported.
/// Returns `Ok(None)` to fall back to `rtdb_eval::ProgramRun`.
#[cfg(test)]
pub fn try_eval_truth(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<Vec<Option<bool>>>> {
    try_eval_truth_with_config(program, batch, execution, execution.context.morsel_config())
}

/// Evaluates `program` over `batch` directly on Arrow column arrays with an
/// explicit [`MorselConfig`], returning three-valued SQL truth per row.
pub fn try_eval_truth_with_config(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
    config: MorselConfig,
) -> Result<Option<Vec<Option<bool>>>> {
    if !admits_morsels(program, batch, execution, config)? {
        return try_eval_truth_serial(program, batch, execution);
    }

    let ranges = config.balanced_morsel_ranges(batch.len, 1, 64);
    let morsels = run_morsels_ordered(
        execution.context.workers(), config,
        &ranges,
        || execution.context.check_cancelled(),
        |_, range, _| Ok(morsel_truth(program, batch, range.clone(), execution)?.map(|truth| truths(&truth.rows))),
    )?;

    let Some(morsels) = morsels.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(batch.len);
    for morsel in morsels {
        out.extend(morsel);
    }
    Ok(Some(out))
}

fn try_eval_truth_serial(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<Vec<Option<bool>>>> {
    execution.context.check_cancelled()?;
    let Some(truth) = try_eval_truth_bits(program.root(), batch, execution)? else {
        return Ok(None);
    };
    Ok(Some(truths(&truth.rows)))
}

fn truths(rows: &TruthRows) -> Vec<Option<bool>> {
    (0..rows.len()).map(|row| rows.truth(row)).collect()
}

/// Fast zero-row AST + Arrow column compatibility probe so unsupported fallback
/// expressions never spawn worker threads.
fn supports_parallel_vectorized_filter(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<bool> {
    let memory = execution.context.memory();
    let Some(empty_view) = slice_arrow_batch_readonly(batch, 0..0, memory)? else {
        return Ok(false);
    };
    Ok(try_eval_truth_bits(program.root(), &empty_view, execution)?.is_some())
}

/// The rows of a morsel that pass every stage, unless none do, and the number of rows that each stage kept.
type FilteredMorsel = (Option<ColumnBatch>, Vec<usize>);

/// Evaluates all compiled filter `programs` AND filters `batch` into ordered
/// surviving morsel batches in parallel across cores.
///
/// Returns:
/// - `Ok(None)` if `batch` is below `config.min_parallel_rows`, `max_threads <= 1`,
///   contains non-Arrow columns, or any stage requires `ProgramRun` fallback (no
///   worker threads are spawned for a failed preflight).
/// - `Ok(Some((batches, stage_rows)))` where `batches` are the non-empty filtered
///   morsels in **exact ascending morsel order**, and `stage_rows[i]` is the total
///   number of rows surviving stage `i`.
pub(crate) fn try_filter_batch_parallel(
    batch: &ColumnBatch,
    programs: &[Program],
    execution: &ExpressionExecution,
    config: MorselConfig,
) -> Result<Option<(Vec<ColumnBatch>, Vec<usize>)>> {
    if !step::parallel_stages(programs.len(), config.should_parallelize(batch.len)) {
        return Ok(None);
    }
    execution.context.check_cancelled()?;
    for program in programs {
        if !supports_parallel_vectorized_filter(program, batch, execution)? {
            return Ok(None);
        }
    }

    let ranges = config.balanced_morsel_ranges(batch.len, 1, 64);
    let morsels = run_morsels_ordered(
        execution.context.workers(), config,
        &ranges,
        || execution.context.check_cancelled(),
        |_, range, _| filter_morsel(batch, programs, range.clone(), execution),
    )?;
    Ok(morsels.into_iter().collect::<Option<Vec<_>>>().map(|morsels| gathered(morsels, programs.len())))
}

/// Runs every stage over the rows `range` of a batch.
fn filter_morsel(
    batch: &ColumnBatch,
    programs: &[Program],
    range: Range<usize>,
    execution: &ExpressionExecution,
) -> Result<Option<FilteredMorsel>> {
    let memory = execution.context.memory();
    let Some(mut current) = slice_arrow_batch_for_filter(batch, range.clone(), memory)? else {
        return Ok(None);
    };
    let mut stage_counts = Vec::with_capacity(programs.len());
    let mut pass_through = true;
    for program in programs {
        let Some(selection) = try_eval_predicate_selection_serial(program, &current, execution)? else {
            return Ok(None);
        };
        let kept = selection.count();
        stage_counts.push(kept);
        if step::morsel_ends(kept) {
            return Ok(Some((None, stage_counts)));
        }
        if step::selection_drops(kept, current.len) {
            current = selected_rows(current, &selection, memory)?;
            pass_through = false;
        }
    }
    if pass_through {
        // Retain parent's live reservation cleanly via zero-copy slice.
        drop(current);
        current = batch.try_clone(memory)?.slice(range.start, range.len(), memory)?;
    }
    Ok(Some((Some(current), stage_counts)))
}

/// The selected rows of a morsel, in buffers of their own.
fn selected_rows(
    current: ColumnBatch,
    selection: &PredicateSelection,
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let Some(span) = selection.contiguous_span() else {
        return current.select_predicate(selection, memory);
    };
    // Compact contiguous slice explicitly so output owns its own exact
    // buffers rather than a view backed by the temporary morsel reservation.
    let width = current.columns.len();
    let scratch_bytes = span
        .len()
        .saturating_mul(size_of::<(usize, usize)>())
        .saturating_add(width.saturating_mul(size_of::<usize>()));
    let _scratch = memory.reserve(scratch_bytes)?;
    let all_cols: Vec<usize> = (0..width).collect();
    let rows = rtdb_columnar::picks::laid_out(std::slice::from_ref(&span), selection.count());
    gather_rows(&[&current], &rows, &all_cols, GatherCustody::Compact, memory)
}

/// The batches of the morsels in their order, and the rows that each stage kept over all of them.
fn gathered(morsels: Vec<FilteredMorsel>, stages: usize) -> (Vec<ColumnBatch>, Vec<usize>) {
    let mut batches = Vec::new();
    let mut totals = vec![0usize; stages];
    for (batch, counts) in morsels {
        for (total, kept) in totals.iter_mut().zip(counts) {
            *total += kept;
        }
        batches.extend(batch.filter(|batch| batch.len > 0));
    }
    (batches, totals)
}

/// The truth of every row of a page, with the charge for its words.
struct FundedTruth {
    rows: TruthRows,
    reservation: Arc<MemoryReservation>,
}

impl FundedTruth {
    fn charge(len: usize, bitmaps: usize, memory: &Arc<MemoryBudget>) -> Option<Arc<MemoryReservation>> {
        memory.try_reserve(words_for(len).checked_mul(size_of::<u64>())?.checked_mul(bitmaps)?)
    }

    fn constant(len: usize, truth: Option<bool>, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let reservation = Self::charge(len, step::constant_bitmaps(truth.is_some()), memory)?;
        Some(Self { rows: TruthRows::constant(len, truth), reservation })
    }

    fn map(self, step: impl FnOnce(TruthRows) -> TruthRows) -> Self {
        Self { rows: step(self.rows), reservation: self.reservation }
    }

    fn joined(self, other: &Self, conjunctive: bool, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let Self { rows, mut reservation } = self;
        if step::gains_known(rows.is_definite(), other.rows.is_definite()) {
            reservation = Self::charge(rows.len(), 2, memory)?;
        }
        Some(Self { rows: rows.joined(&other.rows, conjunctive), reservation })
    }
}

/// The bits of an Arrow bitmap from the first word on.
fn bit_words(bits: &BooleanBuffer) -> Vec<u64> {
    bits.bit_chunks().iter_padded().take(words_for(bits.len())).collect()
}

/// The rows at which every operand is present. `None` when no operand has a null.
fn presence(nulls: [Option<&NullBuffer>; 2]) -> Option<Vec<u64>> {
    match nulls {
        [None, None] => None,
        [Some(one), None] | [None, Some(one)] => Some(bit_words(one.inner())),
        [Some(left), Some(right)] => Some(both(bit_words(left.inner()), &bit_words(right.inner()))),
    }
}

/// The cells of a flat Arrow column. Integers and timestamps are both read as ticks, and [`FlatKind`] tells them apart.
#[derive(Clone, Copy)]
enum Cells<'a> {
    /// A column of the null type.
    Absent,
    Ticks(&'a [i64]),
    Floats(&'a [f64]),
    Bools(&'a BooleanArray),
    Text(&'a StringArray),
    Bytes(&'a BinaryArray),
}

#[derive(Clone, Copy)]
struct FlatCol<'a> {
    cells: Cells<'a>,
    /// `None` only for an absent column of a type that has no kernel.
    kind: Option<FlatKind>,
    /// Present only where a row is null.
    nulls: Option<&'a NullBuffer>,
}

impl FlatCol<'_> {
    /// A column of the null type has no cell to read.
    fn is_absent(&self) -> bool { matches!(self.cells, Cells::Absent) }

    fn has_nulls(&self) -> bool { self.nulls.is_some() }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlatKind {
    Int64,
    Float64,
    Bool,
    Utf8,
    Binary,
    Timestamp(TimeUnit),
}

impl FlatKind {
    fn from_logical(ty: &LogicalType) -> Option<Self> {
        match without_nullability(ty) {
            LogicalType::Scalar(ScalarType::I64) => Some(Self::Int64),
            LogicalType::Scalar(ScalarType::F64) => Some(Self::Float64),
            LogicalType::Scalar(ScalarType::Bool) => Some(Self::Bool),
            LogicalType::Scalar(ScalarType::Utf8) => Some(Self::Utf8),
            LogicalType::Scalar(ScalarType::Binary) => Some(Self::Binary),
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(_) }) => {
                Some(Self::Timestamp(*unit))
            }
            _ => None,
        }
    }
}

/// A literal that compares with the cells of a column of its kind.
#[derive(Clone, Copy)]
enum FlatScalar<'a> {
    Null,
    Ticks(i64),
    Float(f64),
    Bool(bool),
    Text(&'a str),
    Bytes(&'a [u8]),
}

impl<'a> FlatScalar<'a> {
    fn from_value(value: &'a Value, expected: FlatKind) -> Option<Self> {
        match (value, expected) {
            (Value::Null | Value::Undefined, _) => Some(Self::Null),
            (Value::I64(v), FlatKind::Int64) => Some(Self::Ticks(*v)),
            (Value::F64(v), FlatKind::Float64) => Some(Self::Float(*v)),
            (Value::Bool(v), FlatKind::Bool) => Some(Self::Bool(*v)),
            (Value::Utf8(v), FlatKind::Utf8) => Some(Self::Text(v)),
            (Value::Binary(v), FlatKind::Binary) => Some(Self::Bytes(v)),
            _ => instant_ticks(value, expected).map(Self::Ticks),
        }
    }

    fn is_null(self) -> bool { matches!(self, Self::Null) }

    fn ticks(self) -> Option<i64> { if let Self::Ticks(ticks) = self { Some(ticks) } else { None } }

    fn float(self) -> Option<f64> { if let Self::Float(float) = self { Some(float) } else { None } }

    fn boolean(self) -> Option<bool> { if let Self::Bool(boolean) = self { Some(boolean) } else { None } }

    fn text(self) -> Option<&'a str> { if let Self::Text(text) = self { Some(text) } else { None } }

    fn bytes(self) -> Option<&'a [u8]> { if let Self::Bytes(bytes) = self { Some(bytes) } else { None } }
}

/// The ticks of an instant in the unit of its column.
fn instant_ticks(value: &Value, expected: FlatKind) -> Option<i64> {
    match value {
        Value::Timestamp { value, unit, timezone: Some(_), .. } if expected == FlatKind::Timestamp(*unit) => Some(*value),
        _ => None,
    }
}

fn is_sql_null(value: &Value) -> bool { matches!(value, Value::Null | Value::Undefined) }

/// Whether a column of nulls declared as `kind` compares with `value` without a type error that `ProgramRun` reports.
fn compares_with_absent(value: &Value, kind: Option<FlatKind>) -> bool {
    match kind {
        Some(kind) => FlatScalar::from_value(value, kind).is_some(),
        None => matches!(
            value,
            Value::Null
                | Value::Undefined
                | Value::I64(_)
                | Value::F64(_)
                | Value::Bool(_)
                | Value::Utf8(_)
                | Value::Binary(_)
                | Value::Timestamp { timezone: Some(_), .. }
        ),
    }
}

fn values_of<T: ArrowPrimitiveType>(array: &dyn Array) -> Option<&[T::Native]> {
    Some(array.as_any().downcast_ref::<PrimitiveArray<T>>()?.values())
}

/// The Arrow column at `index`, and the logical type its page declares, where a kernel may read its cells.
fn arrow_column<'a>(
    batch: &'a ColumnBatch,
    index: usize,
    declared: &LogicalType,
) -> Option<(&'a dyn Array, Option<&'a LogicalType>)> {
    let Column::Arrow { array, field, logical } = batch.columns.get(index)? else {
        return None;
    };
    let same_type = array.data_type() == field.data_type();
    if !step::flat_layout(array.len() == batch.len, same_type, field.metadata().len()) {
        return None;
    }
    let stored = logical.as_ref();
    if !step::typed_column(is_nothing(declared), stored.is_some_and(is_nothing)) {
        return None;
    }
    Some((array.as_ref(), stored))
}

fn is_nothing(logical: &LogicalType) -> bool { matches!(without_nullability(logical), LogicalType::Nothing) }

fn bind_flat_col<'a>(batch: &'a ColumnBatch, index: usize, declared: &LogicalType) -> Option<FlatCol<'a>> {
    let (array, stored) = arrow_column(batch, index, declared)?;
    if array.data_type() == &DataType::Null {
        return Some(FlatCol { cells: Cells::Absent, kind: FlatKind::from_logical(declared), nulls: None });
    }
    let kind = FlatKind::from_logical(declared)?;
    if stored.is_some_and(|stored| FlatKind::from_logical(stored) != Some(kind)) {
        return None;
    }
    let cells = flat_cells(kind, array)?;
    Some(FlatCol { cells, kind: Some(kind), nulls: array.nulls().filter(|nulls| step::has_nulls(nulls.null_count())) })
}

fn flat_cells(kind: FlatKind, array: &dyn Array) -> Option<Cells<'_>> {
    Some(match (kind, array.data_type()) {
        (FlatKind::Int64, DataType::Int64) => Cells::Ticks(values_of::<Int64Type>(array)?),
        (FlatKind::Float64, DataType::Float64) => Cells::Floats(values_of::<Float64Type>(array)?),
        (FlatKind::Bool, DataType::Boolean) => Cells::Bools(array.as_any().downcast_ref()?),
        (FlatKind::Utf8, DataType::Utf8) => Cells::Text(array.as_any().downcast_ref()?),
        (FlatKind::Binary, DataType::Binary) => Cells::Bytes(array.as_any().downcast_ref()?),
        (FlatKind::Timestamp(unit), DataType::Timestamp(stored, Some(_))) => Cells::Ticks(instants_of(unit, stored, array)?),
        _ => return None,
    })
}

/// The ticks of a column of instants, where the page stores them in the unit that the plan declares.
fn instants_of<'a>(unit: TimeUnit, stored: &ArrowTimeUnit, array: &'a dyn Array) -> Option<&'a [i64]> {
    match (unit, stored) {
        (TimeUnit::Second, ArrowTimeUnit::Second) => values_of::<TimestampSecondType>(array),
        (TimeUnit::Millisecond, ArrowTimeUnit::Millisecond) => values_of::<TimestampMillisecondType>(array),
        (TimeUnit::Microsecond, ArrowTimeUnit::Microsecond) => values_of::<TimestampMicrosecondType>(array),
        (TimeUnit::Nanosecond, ArrowTimeUnit::Nanosecond) => values_of::<TimestampNanosecondType>(array),
        _ => None,
    }
}

fn bind_plain_nullability_col<'a>(batch: &'a ColumnBatch, index: usize, declared: &LogicalType) -> Option<&'a dyn Array> {
    let (array, _) = arrow_column(batch, index, declared)?;
    exact_nulls(array.data_type()).then_some(array)
}

/// Whether `array.nulls()` is exact: so it is for the scalar, primitive, byte and null arrays. The nullness of a union lives
/// inside its child legs, not in the top-level null buffer.
fn exact_nulls(data_type: &DataType) -> bool {
    matches!(
        data_type,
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

fn unwrap_literal_or_param(node: &ProgramNode, execution: &ExpressionExecution) -> Option<Value> {
    match node {
        ProgramNode::Lowered(LoweredNode::Literal { value, .. }) => Some(value.clone()),
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) => {
            if let ProgramNode::Lowered(LoweredNode::Literal { value, .. }) = inner.as_ref() {
                Some(value.clone())
            } else {
                None
            }
        }
        ProgramNode::Lowered(LoweredNode::Parameter { index, .. }) => {
            let inputs = ExpressionInputs { parameters: &execution.parameters, outer: &execution.outer };
            inputs.parameter_value(*index).ok()
        }
        _ => None,
    }
}

enum Operand<'a> {
    Col(FlatCol<'a>),
    Val(Value),
}

fn bind_operand<'a>(
    node: &ProgramNode,
    batch: &'a ColumnBatch,
    execution: &ExpressionExecution,
) -> Option<Operand<'a>> {
    if let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = node {
        return bind_flat_col(batch, *index, data_type).map(Operand::Col);
    }
    unwrap_literal_or_param(node, execution).map(Operand::Val)
}

fn try_eval_truth_bits(
    node: &ProgramNode,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    execution.context.check_cancelled()?;
    let memory = execution.context.memory();
    match node {
        ProgramNode::Lowered(LoweredNode::Literal { value, .. }) => Ok(literal_truth(value, batch.len, memory)),
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. })
            if matches!(inner.as_ref(), ProgramNode::Lowered(LoweredNode::Literal { .. })) =>
        {
            try_eval_truth_bits(inner, batch, execution)
        }
        ProgramNode::Lowered(LoweredNode::Column { index, data_type }) => Ok(column_truth(batch, *index, data_type, memory)),
        ProgramNode::Lowered(LoweredNode::Unary { op: UnaryOp::Not, input, .. }) => {
            Ok(try_eval_truth_bits(input, batch, execution)?.map(|truth| truth.map(TruthRows::negated)))
        }
        ProgramNode::Lowered(LoweredNode::Unary { op, input, .. }) => tested_truth(*op, input, batch, execution),
        _ => connective_truth(node, batch, execution),
    }
}

fn literal_truth(value: &Value, len: usize, memory: &Arc<MemoryBudget>) -> Option<FundedTruth> {
    match value {
        Value::Bool(truth) => FundedTruth::constant(len, Some(*truth), memory),
        Value::Null | Value::Undefined => FundedTruth::constant(len, None, memory),
        _ => None,
    }
}

/// The truth of a column that stands alone as a condition.
fn column_truth(batch: &ColumnBatch, index: usize, declared: &LogicalType, memory: &Arc<MemoryBudget>) -> Option<FundedTruth> {
    let col = bind_flat_col(batch, index, declared)?;
    match col.cells {
        Cells::Absent => FundedTruth::constant(batch.len, None, memory),
        Cells::Bools(cells) => {
            let reservation = FundedTruth::charge(batch.len, step::column_bitmaps(col.has_nulls()), memory)?;
            let rows = TruthRows::compared(bit_words(cells.values()), presence([col.nulls, None]), batch.len);
            Some(FundedTruth { rows, reservation })
        }
        _ => None,
    }
}

/// `IS NULL` is `IS UNKNOWN` and `IS NOT NULL` is `IS NOT UNKNOWN` of the operand's presence: a present row is known and an
/// absent one unknown.
fn definite_test(op: UnaryOp) -> Option<Definite> {
    match op {
        UnaryOp::IsNull | UnaryOp::IsUnknown => Some(Definite::IsUnknown),
        UnaryOp::IsNotNull => Some(Definite::IsKnown),
        UnaryOp::IsTrue => Some(Definite::IsTrue),
        UnaryOp::IsFalse => Some(Definite::IsFalse),
        _ => None,
    }
}

fn tested_truth(
    op: UnaryOp,
    input: &ProgramNode,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let memory = execution.context.memory();
    let Some(test) = definite_test(op) else {
        return Ok(None);
    };
    if matches!(op, UnaryOp::IsNull | UnaryOp::IsNotNull) {
        if let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = input {
            return Ok(column_presence(op, batch, *index, data_type, memory));
        }
        if let Some(value) = unwrap_literal_or_param(input, execution) {
            let present = (!is_sql_null(&value)).then_some(true);
            return Ok(FundedTruth::constant(batch.len, present, memory).map(|truth| truth.map(|rows| rows.tested(test))));
        }
    }
    Ok(try_eval_truth_bits(input, batch, execution)?.map(|truth| truth.map(|rows| rows.tested(test))))
}

/// `IS NULL` and `IS NOT NULL` of a column, read off its null buffer.
fn column_presence(
    op: UnaryOp,
    batch: &ColumnBatch,
    index: usize,
    declared: &LogicalType,
    memory: &Arc<MemoryBudget>,
) -> Option<FundedTruth> {
    let len = batch.len;
    let array = bind_plain_nullability_col(batch, index, declared)?;
    let reservation = FundedTruth::charge(len, step::column_bitmaps(false), memory)?;
    let there = match array.nulls() {
        _ if array.data_type() == &DataType::Null => vec![0u64; words_for(len)],
        Some(nulls) => bit_words(nulls.inner()),
        None => vec![!0u64; words_for(len)],
    };
    let is_there = TruthRows::compared(there, None, len);
    let rows = if matches!(op, UnaryOp::IsNull) { is_there.negated() } else { is_there };
    Some(FundedTruth { rows, reservation })
}

fn connective_truth(
    node: &ProgramNode,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    match node {
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::And { left, right, .. }))
        | ProgramNode::Lowered(LoweredNode::Binary { op: BinaryOp::And, left, right, .. }) => {
            joined_truth(left, right, true, batch, execution)
        }
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Or { left, right, .. }))
        | ProgramNode::Lowered(LoweredNode::Binary { op: BinaryOp::Or, left, right, .. }) => {
            joined_truth(left, right, false, batch, execution)
        }
        ProgramNode::Lowered(LoweredNode::Binary { op, left, right, .. }) => {
            eval_comparison(*op, left, right, batch, execution)
        }
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::In { input, values, negated, .. })) => {
            eval_in_set(input, values, *negated, batch, execution)
        }
        _ => Ok(None),
    }
}

fn joined_truth(
    left: &ProgramNode,
    right: &ProgramNode,
    conjunctive: bool,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let Some(lhs) = try_eval_truth_bits(left, batch, execution)? else {
        return Ok(None);
    };
    let Some(rhs) = try_eval_truth_bits(right, batch, execution)? else {
        return Ok(None);
    };
    Ok(lhs.joined(&rhs, conjunctive, execution.context.memory()))
}

fn eval_comparison(
    op: BinaryOp,
    left: &ProgramNode,
    right: &ProgramNode,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let (Some(lhs), Some(rhs), Some(admits)) = (
        bind_operand(left, batch, execution),
        bind_operand(right, batch, execution),
        op.relation().map(Admits::of),
    ) else {
        return Ok(None);
    };
    match (lhs, rhs) {
        (Operand::Col(col), Operand::Val(val)) => eval_col_vs_scalar(admits, col, &val, batch.len, execution),
        (Operand::Val(val), Operand::Col(col)) => {
            eval_col_vs_scalar(admits.mirrored(), col, &val, batch.len, execution)
        }
        (Operand::Col(left), Operand::Col(right)) => eval_col_vs_col(admits, left, right, batch.len, execution),
        (Operand::Val(_), Operand::Val(_)) => Ok(None),
    }
}

fn eval_col_vs_scalar(
    admits: Admits,
    col: FlatCol<'_>,
    val: &Value,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let memory = execution.context.memory();
    if col.is_absent() && !compares_with_absent(val, col.kind) {
        return Ok(None);
    }
    if step::answer_unknown(is_sql_null(val), col.is_absent()) {
        return Ok(FundedTruth::constant(len, None, memory));
    }
    let Some(literal) = col.kind.and_then(|kind| FlatScalar::from_value(val, kind)) else {
        return Ok(None);
    };
    let Some(reservation) = FundedTruth::charge(len, step::column_bitmaps(col.has_nulls()), memory) else {
        return Ok(None);
    };
    let Some(matched) = matched_scalar(admits, col.cells, literal, len, execution)? else {
        return Ok(None);
    };
    Ok(Some(FundedTruth { rows: TruthRows::compared(matched, presence([col.nulls, None]), len), reservation }))
}

/// The rows whose cell stands to a literal as `admits` asks. `None` where the kinds have no kernel.
fn matched_scalar(
    admits: Admits,
    cells: Cells<'_>,
    literal: FlatScalar<'_>,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<Vec<u64>>> {
    let matched = match (cells, literal) {
        (Cells::Ticks(cells), FlatScalar::Ticks(literal)) => {
            integers_against(cells, literal, admits, || execution.context.check_cancelled())?
        }
        (Cells::Floats(cells), FlatScalar::Float(literal)) => {
            let literal = literal.to_bits();
            cells_where(cells, |cell: f64| double_admitted(admits, cell.to_bits(), literal), || execution.context.check_cancelled())?
        }
        (Cells::Bools(cells), FlatScalar::Bool(literal)) => {
            let on = |value: bool| admits.admits(scalar_order::bools(value, literal));
            chosen(bit_words(cells.values()), on(true), on(false))
        }
        (Cells::Text(cells), FlatScalar::Text(literal)) => {
            let test = |row| admits.admits(flat_truth::texts(cells.value(row).as_bytes(), literal.as_bytes()));
            rows_where(len, test, || execution.context.check_cancelled())?
        }
        (Cells::Bytes(cells), FlatScalar::Bytes(literal)) => {
            rows_where(len, |row| admits.admits(flat_truth::texts(cells.value(row), literal)), || execution.context.check_cancelled())?
        }
        _ => return Ok(None),
    };
    Ok(Some(matched))
}

fn eval_col_vs_col(
    admits: Admits,
    left: FlatCol<'_>,
    right: FlatCol<'_>,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let memory = execution.context.memory();
    if !step::kinds_compare(left.kind.is_some(), right.kind.is_some(), left.kind == right.kind) {
        return Ok(None);
    }
    if left.is_absent() || right.is_absent() {
        return Ok(FundedTruth::constant(len, None, memory));
    }
    let bitmaps = step::pair_bitmaps(left.has_nulls(), right.has_nulls(), matches!(right.cells, Cells::Bools(_)));
    let Some(reservation) = FundedTruth::charge(len, bitmaps, memory) else {
        return Ok(None);
    };
    let Some(matched) = matched_pairs(admits, left.cells, right.cells, len, execution)? else {
        return Ok(None);
    };
    let rows = TruthRows::compared(matched, presence([left.nulls, right.nulls]), len);
    Ok(Some(FundedTruth { rows, reservation }))
}

/// The rows whose two cells stand to each other as `admits` asks. `None` where the kinds have no kernel.
fn matched_pairs(
    admits: Admits,
    left: Cells<'_>,
    right: Cells<'_>,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<Vec<u64>>> {
    let matched = match (left, right) {
        (Cells::Ticks(left), Cells::Ticks(right)) => {
            integers_beside(left, right, admits, || execution.context.check_cancelled())?
        }
        (Cells::Floats(left), Cells::Floats(right)) => {
            let test = |left: f64, right: f64| double_admitted(admits, left.to_bits(), right.to_bits());
            pairs_where(left, right, test, || execution.context.check_cancelled())?
        }
        (Cells::Bools(left), Cells::Bools(right)) => {
            admits.bools(bit_words(left.values()), &bit_words(right.values()))
        }
        (Cells::Text(left), Cells::Text(right)) => {
            let test = |row| admits.admits(flat_truth::texts(left.value(row).as_bytes(), right.value(row).as_bytes()));
            rows_where(len, test, || execution.context.check_cancelled())?
        }
        (Cells::Bytes(left), Cells::Bytes(right)) => {
            rows_where(len, |row| admits.admits(flat_truth::texts(left.value(row), right.value(row))), || execution.context.check_cancelled())?
        }
        _ => return Ok(None),
    };
    Ok(Some(matched))
}

/// The present values of an `IN` list: walked while they are few, hashed when they are many.
enum Members<T> {
    Few(Vec<T>),
    Many { set: HashSet<T>, _charge: Arc<MemoryReservation> },
}

impl<T: Eq + Hash> Members<T> {
    /// The members that `read` finds a value in.
    fn collect<'a>(
        members: &[FlatScalar<'a>],
        read: impl Fn(FlatScalar<'a>) -> Option<T>,
        memory: &Arc<MemoryBudget>,
    ) -> Option<Self> {
        let values: Vec<T> = members.iter().copied().filter_map(read).collect();
        if step::few_members(values.len()) {
            return Some(Self::Few(values));
        }
        let charge = memory.try_reserve(values.len().saturating_mul(size_of::<T>() * 2))?;
        Some(Self::Many { set: values.into_iter().collect(), _charge: charge })
    }

    fn contains(&self, value: &T) -> bool {
        match self {
            Self::Few(values) => values.contains(value),
            Self::Many { set, .. } => set.contains(value),
        }
    }

    /// The rows whose cell, read by `read`, is a member. Which list it is gets asked once.
    fn scan<C: Copy>(&self, cells: &[C], execution: &ExpressionExecution, read: impl Fn(C) -> T) -> Result<Vec<u64>> {
        match self {
            Self::Few(values) => cells_where(cells, |cell| values.contains(&read(cell)), || execution.context.check_cancelled()),
            Self::Many { set, .. } => cells_where(cells, |cell| set.contains(&read(cell)), || execution.context.check_cancelled()),
        }
    }
}

/// The bits every float SQL calls equal to `value` shares.
fn equality_bits(value: f64) -> u64 { float_bits::numeric(value.to_bits()) }

fn listed_values(candidates: &[ProgramNode], execution: &ExpressionExecution) -> Option<Vec<Value>> {
    candidates.iter().map(|candidate| unwrap_literal_or_param(candidate, execution)).collect()
}

fn eval_in_set(
    input: &ProgramNode,
    values: &[ProgramNode],
    negated: bool,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let memory = execution.context.memory();
    let len = batch.len;

    let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = input else {
        return Ok(None);
    };
    let Some(col) = bind_flat_col(batch, *index, data_type) else {
        return Ok(None);
    };

    if values.is_empty() {
        return Ok(FundedTruth::constant(len, Some(negated), memory));
    }

    // Collect all candidate literals/parameters first. Any non-literal candidate falls back.
    let Some(listed) = listed_values(values, execution) else {
        return Ok(None);
    };

    if col.is_absent() {
        let comparable = listed.iter().all(|value| compares_with_absent(value, col.kind));
        return Ok(if comparable { FundedTruth::constant(len, None, memory) } else { None });
    }
    eval_members(col, &listed, negated, len, execution)
}

/// `IN` over a column that has cells, against a list that is not empty.
fn eval_members(
    col: FlatCol<'_>,
    listed: &[Value],
    negated: bool,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let Some(members) = col.kind.and_then(|kind| flat_members(listed, kind)) else {
        return Ok(None);
    };
    let absent = members.iter().any(|member| member.is_null());
    let bitmaps = step::member_bitmaps(absent, col.has_nulls());
    let Some(reservation) = FundedTruth::charge(len, bitmaps, execution.context.memory()) else {
        return Ok(None);
    };

    let Some(matched) = matched_members(col.cells, &members, len, execution)? else {
        return Ok(None);
    };
    let rows = TruthRows::within(matched, presence([col.nulls, None]), absent, len);
    Ok(Some(FundedTruth { rows: if negated { rows.negated() } else { rows }, reservation }))
}

/// The members in the kind of their column. `None` when one of them has another kind.
fn flat_members(listed: &[Value], kind: FlatKind) -> Option<Vec<FlatScalar<'_>>> {
    listed.iter().map(|value| FlatScalar::from_value(value, kind)).collect()
}

/// The rows whose cell is a member. Every member that is not null has the column's kind, so each reading of the members
/// drops the nulls alone.
fn matched_members<'a>(
    cells: Cells<'a>,
    members: &[FlatScalar<'a>],
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<Vec<u64>>> {
    let memory = execution.context.memory();
    match cells {
        Cells::Absent => Ok(None),
        Cells::Ticks(cells) => Members::collect(members, FlatScalar::ticks, memory)
            .map(|set| set.scan(cells, execution, |cell| cell))
            .transpose(),
        Cells::Floats(cells) => Members::collect(members, |member| member.float().map(equality_bits), memory)
            .map(|set| set.scan(cells, execution, equality_bits))
            .transpose(),
        Cells::Bools(cells) => {
            let (on_true, on_false) = named_sides(members);
            Ok(Some(chosen(bit_words(cells.values()), on_true, on_false)))
        }
        Cells::Text(cells) => Members::collect(members, FlatScalar::text, memory)
            .map(|set| rows_where(len, |row| set.contains(&cells.value(row)), || execution.context.check_cancelled()))
            .transpose(),
        Cells::Bytes(cells) => Members::collect(members, FlatScalar::bytes, memory)
            .map(|set| rows_where(len, |row| set.contains(&cells.value(row)), || execution.context.check_cancelled()))
            .transpose(),
    }
}

/// Whether the booleans name true, and whether they name false.
fn named_sides(members: &[FlatScalar<'_>]) -> (bool, bool) {
    let booleans = members.iter().filter_map(|member| member.boolean());
    booleans.fold((false, false), |(on_true, on_false), value| step::member_sides(on_true, on_false, value))
}
