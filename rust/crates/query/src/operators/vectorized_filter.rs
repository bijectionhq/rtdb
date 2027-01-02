//! Direct columnar Arrow filter evaluation over `rtdb_eval::Program` trees.
//!
//! Evaluates common SQL predicates (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IS NULL`,
//! `IS NOT NULL`, `IS TRUE`, `IS FALSE`, `IS UNKNOWN`, `AND`, `OR`, `NOT`, `IN`,
//! `NOT IN`, `LIKE`, `ILIKE`) directly on Arrow `ColumnBatch` primitive/byte arrays using 64-bit
//! word-parallel Kleene three-valued logic bitmasks, with zero per-row `Value`
//! boxing. `truth_rows` decides what the words mean; this file binds columns to it. Any unsupported expression, coercion, or column layout returns
//! `Ok(None)` so the caller falls back cleanly to `rtdb_eval::ProgramRun`.
//! A soft miss fills its ordered slot. Only errors may stop the ordered driver
//! before every slot is filled. Collect the entire attempt before publishing.

use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, StringArray,
    types::{
        Date32Type, Date64Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    },
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    ColumnBatch, PredicateSelection,
    gather::{GatherCustody, gather_rows},
};
use rtdb_eval::{LikePattern, LoweredNode, Program, ProgramNode, SelectionNode};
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

use super::arrow_window::ArrowWindow;
use super::expression_execution_step;
use super::expression_execution::ExpressionExecution;
use super::morsel::{
    MorselConfig, run_morsels_ordered, slice_arrow_batch_for_filter, slice_arrow_batch_readonly,
};
use super::reduction::without_nullability;
use super::flat_scan::{integers_against, integers_beside};
use super::cell_scan::{cells_where, double_admitted, pairs_where, rows_where};
use super::truth_rows::{Admits, TruthRows, both, chosen, placed, words_for};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vectorized_filter_step;
use vectorized_filter_step as step;
#[cfg(test)]
mod tests;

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
        let attempt = try_eval_predicate_selection_with_config(program, batch, self, config);
        match expression_execution_step::vector_eval_outcome(attempt) {
            Some(result) => result,
            None => self.eval_program_selection_fallback(program, batch),
        }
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
        let attempt = try_eval_truth_with_config(program, batch, self, config);
        match expression_execution_step::vector_eval_outcome(attempt) {
            Some(result) => result,
            None => self.eval_program_truth_fallback(program, batch),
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
    supports_parallel_vectorized_filter(std::slice::from_ref(program), batch, execution)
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
    try_stage_selection(std::slice::from_ref(program), batch, execution, |_| {})
}

/// Intersect the true lanes of successive total kernels in the first bitmap.
/// A miss discards the attempt, so a fallible expression still sees only rows kept by earlier stages.
/// Counts are provisional until the entire selection is funded.
pub(super) fn try_stage_selection(
    programs: &[Program],
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
    mut record: impl FnMut(usize),
) -> Result<Option<PredicateSelection>> {
    let Some((first, rest)) = programs.split_first() else { return Ok(None) };
    let Some(FundedTruth { rows, mut reservation }) = try_eval_truth_bits(first.root(), batch, execution)? else {
        return Ok(None);
    };
    let len = rows.len();
    // Passing clears the unused tail of the last word as well as the unknown lanes.
    let mut words = rows.passing(Definite::IsTrue);
    for program in rest {
        let kept = words.iter().map(|word| word.count_ones() as usize).sum();
        if step::morsel_ends(kept) { break; }
        record(kept);
        let Some(next) = try_eval_truth_bits(program.root(), batch, execution)? else { return Ok(None) };
        words = both(words, &next.rows.passing(Definite::IsTrue));
    }
    // Buffer::from_vec moves the same words. Transfer their existing charge before exposing any selection to the
    // caller.
    let lease = super::sole(&mut reservation)?;
    let bound = PredicateSelection::bitmap_bound(len);
    if let Err(error) = lease.cover(bound) {
        return step::selection_failure(error.is_memory_exhausted(), error);
    }
    let bits = BooleanBuffer::new(Buffer::from_vec(words), 0, len);
    let selection = PredicateSelection::settled(bits, reservation)?;
    record(selection.count());
    Ok(Some(selection))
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
    programs: &[Program],
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<bool> {
    let memory = execution.context.memory();
    let Some(empty_view) = slice_arrow_batch_readonly(batch, 0..0, memory)? else {
        return Ok(false);
    };
    for program in programs {
        if try_eval_truth_bits(program.root(), &empty_view, execution)?.is_none() {
            return Ok(false);
        }
    }
    Ok(true)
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
    if !supports_parallel_vectorized_filter(programs, batch, execution)? { return Ok(None); }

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
    let Some(current) = slice_arrow_batch_for_filter(batch, range.clone(), memory)? else {
        return Ok(None);
    };
    let mut stage_counts = Vec::with_capacity(programs.len());
    let Some(selection) = try_stage_selection(programs, &current, execution, |kept| stage_counts.push(kept))? else {
        return Ok(None);
    };
    if selection.is_empty() { return Ok(Some((None, stage_counts))); }
    let output = selected_rows(batch, range, current, &selection, memory)?;
    Ok(Some((Some(output), stage_counts)))
}

/// The temporary view cannot outlive this worker. A retained slice must take its owners from the parent.
fn selected_rows(
    batch: &ColumnBatch,
    range: Range<usize>,
    current: ColumnBatch,
    selection: &PredicateSelection,
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    if !step::selection_drops(selection.count(), current.len) {
        drop(current);
        return batch.try_clone(memory)?.slice(range.start, range.len(), memory);
    }
    let Some(span) = selection.contiguous_span() else {
        return current.select_predicate(selection, memory);
    };
    let rows = range.start + span.start..range.start + span.end;
    if batch.filter_slice_fits(rows.clone(), memory) {
        drop(current);
        return batch.try_clone(memory)?.slice(rows.start, rows.len(), memory);
    }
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
fn bit_words(bits: ArrowWindow<&BooleanBuffer>) -> Vec<u64> {
    bits.bit_chunks().iter_padded().take(words_for(bits.len())).collect()
}

/// The rows at which every operand is present. `None` when no operand has a null.
fn presence(nulls: [Option<ArrowWindow<&NullBuffer>>; 2]) -> Option<Vec<u64>> {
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
    Int32(&'a [i32]),
    Int16(&'a [i16]),
    Int8(&'a [i8]),
    Floats(&'a [f64]),
    Float32(&'a [f32]),
    Bools(ArrowWindow<&'a BooleanArray>),
    Text(ArrowWindow<&'a StringArray>),
    Bytes(ArrowWindow<&'a BinaryArray>),
    /// Dictionary-encoded UTF-8 column whose dictionary values contain no nulls.
    DictText(&'a [i32], &'a StringArray),
    /// Dictionary-encoded binary column whose dictionary values contain no nulls.
    DictBytes(&'a [i32], &'a BinaryArray),
}

#[derive(Clone, Copy)]
struct FlatCol<'a> {
    cells: Cells<'a>,
    /// `None` only for an absent column of a type that has no kernel.
    kind: Option<FlatKind>,
    /// Present only where a row is null.
    nulls: Option<ArrowWindow<&'a NullBuffer>>,
}

impl FlatCol<'_> {
    /// A column of the null type has no cell to read.
    fn is_absent(&self) -> bool { matches!(self.cells, Cells::Absent) }

    fn has_nulls(&self) -> bool { self.nulls.is_some() }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlatKind {
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Bool,
    Utf8,
    Binary,
    DateDay,
    DateMilli,
    Timestamp(TimeUnit),
}

impl FlatKind {
    fn from_logical(ty: &LogicalType) -> Option<Self> {
        match without_nullability(ty) {
            LogicalType::Scalar(ScalarType::I8) => Some(Self::Int8),
            LogicalType::Scalar(ScalarType::I16) => Some(Self::Int16),
            LogicalType::Scalar(ScalarType::I32) => Some(Self::Int32),
            LogicalType::Scalar(ScalarType::I64) => Some(Self::Int64),
            LogicalType::Scalar(ScalarType::F32) => Some(Self::Float32),
            LogicalType::Scalar(ScalarType::F64) => Some(Self::Float64),
            LogicalType::Scalar(ScalarType::Bool) => Some(Self::Bool),
            LogicalType::Scalar(ScalarType::Utf8) => Some(Self::Utf8),
            LogicalType::Scalar(ScalarType::Binary) => Some(Self::Binary),
            LogicalType::Scalar(ScalarType::DateDay) => Some(Self::DateDay),
            LogicalType::Scalar(ScalarType::DateMilli) => Some(Self::DateMilli),
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(_) }) => {
                Some(Self::Timestamp(*unit))
            }
            _ => None,
        }
    }

    fn is_integer(self) -> bool {
        matches!(self, Self::Int8 | Self::Int16 | Self::Int32 | Self::Int64)
    }

    fn is_float(self) -> bool {
        matches!(self, Self::Float32 | Self::Float64)
    }
}

/// A scalar retains its kind until it meets the column, including the unit of an instant.
#[derive(Clone, Copy)]
enum FlatScalar<'a> {
    Null,
    Integer(i64),
    Instant(i64, TimeUnit),
    DateDay(i32),
    DateMilli(i64),
    Float(f64),
    Bool(bool),
    Text(&'a str),
    Bytes(&'a [u8]),
}

impl<'a> FlatScalar<'a> {
    fn bind(node: &'a ProgramNode, execution: &'a ExpressionExecution) -> Option<Self> {
        let Some(value) = known_scalar(node, execution) else { return Self::arrow_parameter(node, execution) };
        Some(match value {
            Value::Null | Value::Undefined => Self::Null,
            Value::I8(v) => Self::Integer(i64::from(*v)),
            Value::I16(v) => Self::Integer(i64::from(*v)),
            Value::I32(v) => Self::Integer(i64::from(*v)),
            Value::I64(v) => Self::Integer(*v),
            Value::F32(v) => Self::Float(f64::from(*v)),
            Value::F64(v) => Self::Float(*v),
            Value::Bool(v) => Self::Bool(*v),
            Value::Utf8(v) => Self::Text(v),
            Value::Binary(v) => Self::Bytes(v),
            Value::DateDay(v) => Self::DateDay(*v),
            Value::DateMilli(v) => Self::DateMilli(*v),
            Value::Timestamp { value, unit, timezone: Some(_), .. } => Self::Instant(*value, *unit),
            _ => return None,
        })
    }

    /// Only plain cells whose physical value already has execution semantics can be borrowed.
    /// A failed read declines the kernel.
    /// ProgramRun reports it if a row reaches this operand.
    fn arrow_parameter(node: &ProgramNode, execution: &'a ExpressionExecution) -> Option<Self> {
        use rtdb_columnar::{ArrowCell, Raw};
        use rtdb_storage_encoding::{column_type::ColumnKind, scalar_table::scalar_unit};

        let ProgramNode::Lowered(LoweredNode::Parameter { index, .. }) = node else { return None };
        let slot = index.as_usize();
        if slot >= execution.parameters.width() { return None; }
        let ArrowCell { array, field, row } = execution.parameters.arrow_cell(slot)?;
        let readable = row < array.len() && array.nulls().is_none_or(|nulls| nulls.len() == array.len());
        if !step::flat_layout(readable, array.data_type() == field.data_type(), field.metadata().len()) {
            return None;
        }
        match field.data_type() {
            DataType::Null => return field.is_nullable().then_some(Self::Null),
            DataType::Int64 | DataType::Float64 | DataType::Boolean | DataType::Utf8 | DataType::Binary
            | DataType::Timestamp(_, Some(_)) => {}
            _ => return None,
        }
        let Ok(Some(cells)) = rtdb_columnar::Cells::open(array) else { return None };
        Some(match cells.get(row) {
            Ok(None) => Self::Null,
            Ok(Some(Raw::I64(value))) => Self::Integer(value),
            Ok(Some(Raw::F64(value))) => Self::Float(value),
            Ok(Some(Raw::Bool(value))) => Self::Bool(value),
            Ok(Some(Raw::Text(value))) => Self::Text(value),
            Ok(Some(Raw::Bytes(value))) => Self::Bytes(value),
            Ok(Some(Raw::Count64(value))) => {
                let ColumnKind::Timestamp { unit, zoned: true } = cells.kind() else { return None };
                Self::Instant(value, scalar_unit(unit))
            }
            Ok(Some(_)) | Err(_) => return None,
        })
    }

    fn compares_with(self, kind: Option<FlatKind>) -> bool {
        let Some(expected) = kind else { return true };
        match self {
            Self::Null => true,
            Self::Integer(_) => expected.is_integer(),
            Self::Instant(_, unit) => expected == FlatKind::Timestamp(unit),
            Self::DateDay(_) => expected == FlatKind::DateDay,
            Self::DateMilli(_) => expected == FlatKind::DateMilli,
            Self::Float(_) => expected.is_float(),
            Self::Bool(_) => expected == FlatKind::Bool,
            Self::Text(_) => expected == FlatKind::Utf8,
            Self::Bytes(_) => expected == FlatKind::Binary,
        }
    }

    fn is_null(self) -> bool { matches!(self, Self::Null) }

    fn ticks(self) -> Option<i64> {
        match self {
            Self::Integer(ticks) | Self::Instant(ticks, _) | Self::DateMilli(ticks) => Some(ticks),
            Self::DateDay(days) => Some(i64::from(days)),
            _ => None,
        }
    }

    fn float(self) -> Option<f64> { if let Self::Float(float) = self { Some(float) } else { None } }

    fn boolean(self) -> Option<bool> { if let Self::Bool(boolean) = self { Some(boolean) } else { None } }

    fn text(self) -> Option<&'a str> { if let Self::Text(text) = self { Some(text) } else { None } }

    fn bytes(self) -> Option<&'a [u8]> { if let Self::Bytes(bytes) = self { Some(bytes) } else { None } }
}

fn is_sql_null(value: &Value) -> bool { matches!(value, Value::Null | Value::Undefined) }

/// The Arrow column at `index`, and the logical type its page declares, where a kernel may read its cells.
fn arrow_column<'a>(
    batch: &'a ColumnBatch,
    index: usize,
    declared: &LogicalType,
) -> Option<(ArrowWindow<&'a dyn Array>, Option<&'a LogicalType>)> {
    let (array, field, stored) = ArrowWindow::column(batch.columns.get(index)?)?;
    let same_type = array.data_type() == field.data_type();
    if !step::flat_layout(array.len() == batch.len, same_type, field.metadata().len()) {
        return None;
    }
    if !step::typed_column(is_nothing(declared), stored.is_some_and(is_nothing)) {
        return None;
    }
    Some((array, stored))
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

fn flat_cells(kind: FlatKind, array: ArrowWindow<&dyn Array>) -> Option<Cells<'_>> {
    Some(match (kind, array.data_type()) {
        (FlatKind::Int8, DataType::Int8) => Cells::Int8(array.primitives::<Int8Type>()?),
        (FlatKind::Int16, DataType::Int16) => Cells::Int16(array.primitives::<Int16Type>()?),
        (FlatKind::Int32, DataType::Int32) => Cells::Int32(array.primitives::<Int32Type>()?),
        (FlatKind::Int64, DataType::Int64) => Cells::Ticks(array.primitives::<Int64Type>()?),
        (FlatKind::Float32, DataType::Float32) => Cells::Float32(array.primitives::<Float32Type>()?),
        (FlatKind::Float64, DataType::Float64) => Cells::Floats(array.primitives::<Float64Type>()?),
        (FlatKind::Bool, DataType::Boolean) => Cells::Bools(array.downcast()?),
        (FlatKind::Utf8, DataType::Utf8) => Cells::Text(array.downcast()?),
        (FlatKind::Utf8, DataType::Dictionary(key, val))
            if matches!(key.as_ref(), DataType::Int32) && matches!(val.as_ref(), DataType::Utf8) =>
        {
            let (keys, values) = array.dictionary::<Int32Type>()?;
            let values = values.as_any().downcast_ref::<StringArray>()?;
            if values.null_count() != 0 { return None; }
            Cells::DictText(keys, values)
        }
        (FlatKind::Binary, DataType::Binary) => Cells::Bytes(array.downcast()?),
        (FlatKind::Binary, DataType::Dictionary(key, val))
            if matches!(key.as_ref(), DataType::Int32) && matches!(val.as_ref(), DataType::Binary) =>
        {
            let (keys, values) = array.dictionary::<Int32Type>()?;
            let values = values.as_any().downcast_ref::<BinaryArray>()?;
            if values.null_count() != 0 { return None; }
            Cells::DictBytes(keys, values)
        }
        (FlatKind::DateDay, DataType::Date32) => Cells::Int32(array.primitives::<Date32Type>()?),
        (FlatKind::DateMilli, DataType::Date64) => Cells::Ticks(array.primitives::<Date64Type>()?),
        (FlatKind::Timestamp(unit), DataType::Timestamp(stored, Some(_))) => Cells::Ticks(instants_of(unit, stored, array)?),
        _ => return None,
    })
}

/// The ticks of a column of instants, where the page stores them in the unit that the plan declares.
fn instants_of<'a>(unit: TimeUnit, stored: &ArrowTimeUnit, array: ArrowWindow<&'a dyn Array>) -> Option<&'a [i64]> {
    match (unit, stored) {
        (TimeUnit::Second, ArrowTimeUnit::Second) => array.primitives::<TimestampSecondType>(),
        (TimeUnit::Millisecond, ArrowTimeUnit::Millisecond) => array.primitives::<TimestampMillisecondType>(),
        (TimeUnit::Microsecond, ArrowTimeUnit::Microsecond) => array.primitives::<TimestampMicrosecondType>(),
        (TimeUnit::Nanosecond, ArrowTimeUnit::Nanosecond) => array.primitives::<TimestampNanosecondType>(),
        _ => None,
    }
}

fn bind_plain_nullability_col<'a>(batch: &'a ColumnBatch, index: usize, declared: &LogicalType) -> Option<ArrowWindow<&'a dyn Array>> {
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

fn known_scalar<'a>(node: &'a ProgramNode, execution: &'a ExpressionExecution) -> Option<&'a Value> {
    match node {
        ProgramNode::Lowered(LoweredNode::Literal { value, .. }) => Some(value),
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) => {
            if let ProgramNode::Lowered(LoweredNode::Literal { value, .. }) = inner.as_ref() {
                Some(value)
            } else {
                None
            }
        }
        ProgramNode::Lowered(LoweredNode::Parameter { index, .. }) => {
            execution.parameters.known_value(index.as_usize())
        }
        _ => None,
    }
}

enum Operand<'a> {
    Col(FlatCol<'a>),
    Val(FlatScalar<'a>),
}

fn bind_operand<'a>(
    node: &'a ProgramNode,
    batch: &'a ColumnBatch,
    execution: &'a ExpressionExecution,
) -> Option<Operand<'a>> {
    if let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = node {
        return bind_flat_col(batch, *index, data_type).map(Operand::Col);
    }
    FlatScalar::bind(node, execution).map(Operand::Val)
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
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) => match inner.as_ref() {
            ProgramNode::Lowered(LoweredNode::Literal { .. }) => try_eval_truth_bits(inner, batch, execution),
            ProgramNode::Lowered(LoweredNode::Unary { op: UnaryOp::IsNull | UnaryOp::IsNotNull, input, .. })
                if matches!(input.as_ref(), ProgramNode::Lowered(LoweredNode::Parameter { data_type, .. }) if data_type.nullable()) =>
            {
                try_eval_truth_bits(inner, batch, execution)
            }
            _ => Ok(None),
        },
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
        let absent = known_scalar(input, execution).map(is_sql_null)
            .or_else(|| FlatScalar::arrow_parameter(input, execution).map(FlatScalar::is_null));
        if let Some(absent) = absent {
            let present = (!absent).then_some(true);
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
        ProgramNode::Lowered(LoweredNode::Like { input, pattern, escape, case_insensitive, negated, .. }) => {
            eval_text_like(input, pattern, *escape, *case_insensitive, *negated, batch, execution)
        }
        _ => Ok(None),
    }
}

/// Literal patterns already have a matcher. For a parameter with one literal run, choose the byte test once per page.
fn eval_text_like(
    input: &ProgramNode,
    pattern: &LikePattern,
    escape: Option<char>,
    case_insensitive: bool,
    negated: bool,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = input else { return Ok(None) };
    let Some(col) = bind_flat_col(batch, *index, data_type) else { return Ok(None) };
    let memory = execution.context.memory();
    let Some(reservation) = FundedTruth::charge(batch.len, step::column_bitmaps(col.has_nulls()), memory) else {
        return Ok(None);
    };
    let run_match = |matcher: &dyn Fn(&str) -> bool| -> Result<Option<Vec<u64>>> {
        match col.cells {
            Cells::Text(cells) => matched_text(cells, execution, matcher).map(Some),
            Cells::DictText(keys, values) => matched_dict_keys(keys, values.len(), execution, |idx| matcher(values.value(idx))).map(Some),
            _ => Ok(None),
        }
    };
    let matched = match pattern {
        LikePattern::Compiled(program) => match run_match(&|text| program.is_match(text))? {
            Some(bits) => bits,
            None => return Ok(None),
        },
        LikePattern::Dynamic(node) => {
            let Some(FlatScalar::Text(pattern)) = FlatScalar::bind(node, execution) else { return Ok(None) };
            let run = pattern.trim_matches('%');
            let test = step::text_test(
                case_insensitive, escape.is_some_and(|marker| pattern.contains(marker)),
                run.contains(['%', '_']), pattern.starts_with('%'), pattern.ends_with('%'),
            );
            let bits = match test {
                None => return Ok(None),
                Some(step::TextTest::Exact) => run_match(&|text| text == run)?,
                Some(step::TextTest::Prefix) => run_match(&|text| text.starts_with(run))?,
                Some(step::TextTest::Suffix) => run_match(&|text| text.ends_with(run))?,
                Some(step::TextTest::Contains) => run_match(&|text| text.contains(run))?,
            };
            match bits {
                Some(bits) => bits,
                None => return Ok(None),
            }
        }
    };
    let rows = TruthRows::compared(matched, presence([col.nulls, None]), batch.len);
    Ok(Some(FundedTruth { rows: if negated { rows.negated() } else { rows }, reservation }))
}

/// Evaluates `dict_matches` once per dictionary entry (O(|dict|)), then gathers
/// per-row truth bits via `keys` in O(N) without touching string bytes per row.
fn matched_dict_keys(
    keys: &[i32],
    dict_len: usize,
    execution: &ExpressionExecution,
    dict_matches: impl Fn(usize) -> bool,
) -> Result<Vec<u64>> {
    let mut dict_bits = vec![0u64; words_for(dict_len)];
    for idx in 0..dict_len {
        if idx & 1023 == 0 {
            execution.context.check_cancelled()?;
        }
        if dict_matches(idx)
            && let Some(word) = dict_bits.get_mut(idx >> 6)
        {
            *word |= 1u64 << (idx & 63);
        }
    }
    cells_where(
        keys,
        |key: i32| {
            usize::try_from(key).ok().is_some_and(|idx| {
                dict_bits.get(idx >> 6).is_some_and(|word| (word >> (idx & 63)) & 1 != 0)
            })
        },
        || execution.context.check_cancelled(),
    )
}

fn matched_text(
    cells: ArrowWindow<&StringArray>, execution: &ExpressionExecution, matches: impl Fn(&str) -> bool,
) -> Result<Vec<u64>> {
    rows_where(
        cells.len(),
        |row| step::text_passes(cells.is_valid(row).then(|| matches(cells.value(row)))),
        || execution.context.check_cancelled(),
    )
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
        (Operand::Col(col), Operand::Val(val)) => eval_col_vs_scalar(admits, col, val, batch.len, execution),
        (Operand::Val(val), Operand::Col(col)) => {
            eval_col_vs_scalar(admits.mirrored(), col, val, batch.len, execution)
        }
        (Operand::Col(left), Operand::Col(right)) => eval_col_vs_col(admits, left, right, batch.len, execution),
        (Operand::Val(_), Operand::Val(_)) => Ok(None),
    }
}

fn eval_col_vs_scalar(
    admits: Admits,
    col: FlatCol<'_>,
    literal: FlatScalar<'_>,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let memory = execution.context.memory();
    if !literal.compares_with(col.kind) {
        return Ok(None);
    }
    if step::answer_unknown(literal.is_null(), col.is_absent()) {
        return Ok(FundedTruth::constant(len, None, memory));
    }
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
        (Cells::Ticks(cells), FlatScalar::Integer(literal) | FlatScalar::Instant(literal, _) | FlatScalar::DateMilli(literal)) => {
            integers_against(cells, literal, admits, || execution.context.check_cancelled())?
        }
        (Cells::Int32(cells), FlatScalar::Integer(literal)) => {
            let literal = i128::from(literal);
            cells_where(cells, |cell: i32| admits.admits(scalar_order::integers(i128::from(cell), literal)), || execution.context.check_cancelled())?
        }
        (Cells::Int32(cells), FlatScalar::DateDay(literal)) => {
            let literal = i128::from(literal);
            cells_where(cells, |cell: i32| admits.admits(scalar_order::integers(i128::from(cell), literal)), || execution.context.check_cancelled())?
        }
        (Cells::Int16(cells), FlatScalar::Integer(literal)) => {
            let literal = i128::from(literal);
            cells_where(cells, |cell: i16| admits.admits(scalar_order::integers(i128::from(cell), literal)), || execution.context.check_cancelled())?
        }
        (Cells::Int8(cells), FlatScalar::Integer(literal)) => {
            let literal = i128::from(literal);
            cells_where(cells, |cell: i8| admits.admits(scalar_order::integers(i128::from(cell), literal)), || execution.context.check_cancelled())?
        }
        (Cells::Floats(cells), FlatScalar::Float(literal)) => {
            let literal = literal.to_bits();
            cells_where(cells, |cell: f64| double_admitted(admits, cell.to_bits(), literal), || execution.context.check_cancelled())?
        }
        (Cells::Float32(cells), FlatScalar::Float(literal)) => {
            let literal = literal.to_bits();
            cells_where(cells, |cell: f32| double_admitted(admits, f64::from(cell).to_bits(), literal), || execution.context.check_cancelled())?
        }
        (Cells::Bools(cells), FlatScalar::Bool(literal)) => {
            let on = |value: bool| admits.admits(scalar_order::bools(value, literal));
            chosen(bit_words(cells.values()), on(true), on(false))
        }
        (Cells::Text(cells), FlatScalar::Text(literal)) => {
            let test = |row| admits.admits(flat_truth::texts(cells.value(row).as_bytes(), literal.as_bytes()));
            rows_where(len, test, || execution.context.check_cancelled())?
        }
        (Cells::DictText(keys, values), FlatScalar::Text(literal)) => {
            matched_dict_keys(keys, values.len(), execution, |idx| {
                admits.admits(flat_truth::texts(values.value(idx).as_bytes(), literal.as_bytes()))
            })?
        }
        (Cells::Bytes(cells), FlatScalar::Bytes(literal)) => {
            rows_where(len, |row| admits.admits(flat_truth::texts(cells.value(row), literal)), || execution.context.check_cancelled())?
        }
        (Cells::DictBytes(keys, values), FlatScalar::Bytes(literal)) => {
            matched_dict_keys(keys, values.len(), execution, |idx| {
                admits.admits(flat_truth::texts(values.value(idx), literal))
            })?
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
        (Cells::Int32(left), Cells::Int32(right)) => {
            pairs_where(left, right, |l: i32, r: i32| admits.admits(scalar_order::integers(i128::from(l), i128::from(r))), || execution.context.check_cancelled())?
        }
        (Cells::Int16(left), Cells::Int16(right)) => {
            pairs_where(left, right, |l: i16, r: i16| admits.admits(scalar_order::integers(i128::from(l), i128::from(r))), || execution.context.check_cancelled())?
        }
        (Cells::Int8(left), Cells::Int8(right)) => {
            pairs_where(left, right, |l: i8, r: i8| admits.admits(scalar_order::integers(i128::from(l), i128::from(r))), || execution.context.check_cancelled())?
        }
        (Cells::Floats(left), Cells::Floats(right)) => {
            let test = |left: f64, right: f64| double_admitted(admits, left.to_bits(), right.to_bits());
            pairs_where(left, right, test, || execution.context.check_cancelled())?
        }
        (Cells::Float32(left), Cells::Float32(right)) => {
            let test = |left: f32, right: f32| double_admitted(admits, f64::from(left).to_bits(), f64::from(right).to_bits());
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

/// The present values of an `IN` list: walked while they are few, sorted and searched when they are many.
enum Members<'a, T> {
    Few(&'a [T]),
    Many(&'a [T]),
}

impl<T: Ord> Members<'_, T> {
    fn contains(&self, value: &T) -> bool {
        match self {
            Self::Few(values) => values.contains(value),
            Self::Many(sorted) => sorted.binary_search(value).is_ok(),
        }
    }

    /// The rows whose cell, read by `read`, is a member. Which list it is gets asked once.
    fn scan<C: Copy>(&self, cells: &[C], execution: &ExpressionExecution, read: impl Fn(C) -> T) -> Result<Vec<u64>> {
        match self {
            Self::Few(values) => cells_where(cells, |cell| values.contains(&read(cell)), || execution.context.check_cancelled()),
            Self::Many(sorted) => cells_where(cells, |cell| sorted.binary_search(&read(cell)).is_ok(), || execution.context.check_cancelled()),
        }
    }
}

/// The bits every float SQL calls equal to `value` shares.
fn equality_bits(value: f64) -> u64 { float_bits::numeric(value.to_bits()) }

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

    if col.is_absent() {
        let comparable = values.iter().all(|node| {
            FlatScalar::bind(node, execution).is_some_and(|value| value.compares_with(col.kind))
        });
        return Ok(if comparable { FundedTruth::constant(len, None, memory) } else { None });
    }
    let Some(kind) = col.kind else { return Ok(None) };
    let scan = MemberScan { listed: values, kind, execution, len, nulls: col.nulls, negated };
    scan.matched_members(col.cells)
}

/// The list and the column share one comparison kind.
/// Search keys borrow the program or its current bindings.
struct MemberScan<'a> {
    listed: &'a [ProgramNode],
    kind: FlatKind,
    execution: &'a ExpressionExecution,
    len: usize,
    nulls: Option<ArrowWindow<&'a NullBuffer>>,
    negated: bool,
}

impl<'a> MemberScan<'a> {
    /// Visits every present key and records a null separately.
    /// An unsupported operand declines the entire kernel.
    fn visit_members(&self, mut add: impl FnMut(FlatScalar<'a>) -> Option<()>) -> Option<bool> {
        let mut absent = false;
        for node in self.listed {
            let member = FlatScalar::bind(node, self.execution)?;
            if !member.compares_with(Some(self.kind)) { return None; }
            if member.is_null() { absent = true; } else { add(member)?; }
        }
        Some(absent)
    }

    fn eval_members(&self, absent: bool, scan: impl FnOnce() -> Result<Vec<u64>>) -> Result<Option<FundedTruth>> {
        let bitmaps = step::member_bitmaps(absent, self.nulls.is_some());
        let Some(reservation) = FundedTruth::charge(self.len, bitmaps, self.execution.context.memory()) else {
            return Ok(None);
        };
        let rows = TruthRows::within(scan()?, presence([self.nulls, None]), absent, self.len);
        Ok(Some(FundedTruth { rows: if self.negated { rows.negated() } else { rows }, reservation }))
    }

    /// Keep up to eight distinct keys inline.
    /// Only the ninth needs a funded sort buffer.
    fn collect<T: Copy + Default + Ord>(
        &self, read: impl Fn(FlatScalar<'a>) -> Option<T>, scan: impl FnOnce(Members<'_, T>) -> Result<Vec<u64>>,
    ) -> Result<Option<FundedTruth>> {
        let mut inline = [T::default(); 8];
        let mut used = 0usize;
        let mut large: Option<(Vec<T>, Arc<MemoryReservation>)> = None;
        let Some(absent) = self.visit_members(|member| {
            let key = read(member)?;
            if let Some((keys, _)) = &mut large {
                keys.push(key);
            } else if !inline.get(..used)?.contains(&key) {
                if step::few_members(used + 1) {
                    *inline.get_mut(used)? = key;
                    used += 1;
                } else {
                    let bytes = self.listed.len().checked_mul(size_of::<T>())?;
                    let charge = self.execution.context.memory().try_reserve(bytes)?;
                    let mut keys = Vec::new();
                    keys.try_reserve_exact(self.listed.len()).ok()?;
                    keys.extend_from_slice(inline.get(..used)?);
                    keys.push(key);
                    large = Some((keys, charge));
                }
            }
            Some(())
        }) else { return Ok(None) };
        let members = if let Some((keys, _)) = &mut large {
            keys.sort_unstable();
            keys.dedup();
            Members::Many(keys.as_slice())
        } else {
            let Some(keys) = inline.get(..used) else { return Ok(None) };
            Members::Few(keys)
        };
        self.eval_members(absent, || scan(members))
    }

    fn named_sides(&self, cells: ArrowWindow<&BooleanArray>) -> Result<Option<FundedTruth>> {
        let mut sides = (false, false);
        let Some(absent) = self.visit_members(|member| {
            sides = step::member_sides(sides.0, sides.1, member.boolean()?);
            Some(())
        }) else { return Ok(None) };
        self.eval_members(absent, || Ok(chosen(bit_words(cells.values()), sides.0, sides.1)))
    }

    fn matched_members(&self, cells: Cells<'a>) -> Result<Option<FundedTruth>> {
        let execution = self.execution;
        match cells {
            Cells::Absent => Ok(None),
            Cells::Ticks(cells) => self.collect(FlatScalar::ticks, |set| set.scan(cells, execution, |cell| cell)),
            Cells::Int32(cells) => self.collect(FlatScalar::ticks, |set| set.scan(cells, execution, i64::from)),
            Cells::Int16(cells) => self.collect(FlatScalar::ticks, |set| set.scan(cells, execution, i64::from)),
            Cells::Int8(cells) => self.collect(FlatScalar::ticks, |set| set.scan(cells, execution, i64::from)),
            Cells::Floats(cells) => self.collect(|member| member.float().map(equality_bits), |set| set.scan(cells, execution, equality_bits)),
            Cells::Float32(cells) => self.collect(|member| member.float().map(equality_bits), |set| set.scan(cells, execution, |cell| equality_bits(f64::from(cell)))),
            Cells::Bools(cells) => self.named_sides(cells),
            Cells::Text(cells) => self.collect(FlatScalar::text, |set| {
                rows_where(self.len, |row| set.contains(&cells.value(row)), || execution.context.check_cancelled())
            }),
            Cells::DictText(keys, values) => self.collect(FlatScalar::text, |set| {
                matched_dict_keys(keys, values.len(), execution, |idx| set.contains(&values.value(idx)))
            }),
            Cells::Bytes(cells) => self.collect(FlatScalar::bytes, |set| {
                rows_where(self.len, |row| set.contains(&cells.value(row)), || execution.context.check_cancelled())
            }),
            Cells::DictBytes(keys, values) => self.collect(FlatScalar::bytes, |set| {
                matched_dict_keys(keys, values.len(), execution, |idx| set.contains(&values.value(idx)))
            }),
        }
    }
}
