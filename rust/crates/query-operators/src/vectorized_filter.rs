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
use rtdb_value::{
    error::Result,
    logical::{LogicalType, ScalarType, TimeUnit},
    order::TotalF64,
    truth::{Definite, Relation},
    value::Value,
};

use crate::expression_execution::{ExpressionExecution, ExpressionInputs};
use crate::morsel::{
    MorselConfig, run_morsels_ordered, slice_arrow_batch_for_filter, slice_arrow_batch_readonly,
};
use crate::reduction::without_nullability;
use crate::truth_rows::{Admits, TruthRows, both, chosen, decided_words, packed, placed, words_for};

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
    if !config.should_parallelize(batch.len) {
        return try_eval_predicate_selection_serial(program, batch, execution);
    }
    let memory = execution.context.memory();
    execution.context.check_cancelled()?;
    if !supports_parallel_vectorized_filter(program, batch, execution)? {
        return try_eval_predicate_selection_serial(program, batch, execution);
    }

    let ranges = config.balanced_morsel_ranges(batch.len, 1, 64);
    let morsels = run_morsels_ordered(
        config,
        &ranges,
        || execution.context.check_cancelled(),
        |_, range, _| {
            let Some(view) = slice_arrow_batch_readonly(batch, range.clone(), memory)? else {
                return Ok(None);
            };
            let Some(FundedTruth { rows, reservation }) = try_eval_truth_bits(program.root(), &view, execution)? else {
                return Ok(None);
            };
            Ok(Some((rows.passing(Definite::IsTrue), reservation)))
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
    if bound > lease.bytes() && let Err(error) = lease.grow_to(bound) {
        if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) {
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
    if !config.should_parallelize(batch.len) {
        return try_eval_truth_serial(program, batch, execution);
    }
    let memory = execution.context.memory();
    execution.context.check_cancelled()?;
    if !supports_parallel_vectorized_filter(program, batch, execution)? {
        return try_eval_truth_serial(program, batch, execution);
    }

    let ranges = config.balanced_morsel_ranges(batch.len, 1, 64);
    let morsels = run_morsels_ordered(
        config,
        &ranges,
        || execution.context.check_cancelled(),
        |_, range, _| {
            let Some(view) = slice_arrow_batch_readonly(batch, range.clone(), memory)? else {
                return Ok(None);
            };
            let Some(truth) = try_eval_truth_bits(program.root(), &view, execution)? else {
                return Ok(None);
            };
            Ok(Some(truths(&truth.rows)))
        },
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
    if programs.is_empty() || !config.should_parallelize(batch.len) {
        return Ok(None);
    }
    let memory = execution.context.memory();
    execution.context.check_cancelled()?;
    for program in programs {
        if !supports_parallel_vectorized_filter(program, batch, execution)? {
            return Ok(None);
        }
    }

    let ranges = config.balanced_morsel_ranges(batch.len, 1, 64);
    let width = batch.columns.len();
    let stage_count = programs.len();

    let morsel_results = run_morsels_ordered(
        config,
        &ranges,
        || execution.context.check_cancelled(),
        |_, range, _| -> Result<Option<(Option<ColumnBatch>, Vec<usize>)>> {
            let Some(mut current) = slice_arrow_batch_for_filter(batch, range.clone(), memory)? else {
                return Ok(None);
            };
            let mut stage_counts = Vec::with_capacity(stage_count);
            let mut pass_through = true;
            for program in programs {
                let Some(selection) = try_eval_predicate_selection_serial(program, &current, execution)? else {
                    return Ok(None);
                };
                let kept = selection.count();
                stage_counts.push(kept);
                if kept == 0 {
                    return Ok(Some((None, stage_counts)));
                }
                if kept < current.len {
                    if let Some(span) = selection.contiguous_span() {
                        // Compact contiguous slice explicitly so output owns its own exact
                        // buffers rather than a view backed by the temporary morsel reservation.
                        let scratch_bytes = span
                            .len()
                            .saturating_mul(size_of::<(usize, usize)>())
                            .saturating_add(width.saturating_mul(size_of::<usize>()));
                        let _scratch = memory.reserve(scratch_bytes)?;
                        let all_cols: Vec<usize> = (0..width).collect();
                        let rows: Vec<(usize, usize)> = span.map(|r| (0, r)).collect();
                        current = gather_rows(&[&current], &rows, &all_cols, GatherCustody::Compact, memory)?;
                    } else {
                        current = current.select_predicate(&selection, memory)?;
                    }
                    pass_through = false;
                }
            }
            let out_batch = if pass_through {
                // Retain parent's live reservation cleanly via zero-copy slice.
                drop(current);
                batch.try_clone(memory)?.slice(range.start, range.len(), memory)?
            } else {
                current
            };
            Ok(Some((Some(out_batch), stage_counts)))
        },
    )?;

    let Some(morsel_results) = morsel_results.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };

    let mut out_batches = Vec::new();
    let mut totals = vec![0usize; stage_count];
    for (maybe_batch, counts) in morsel_results {
        for (dst, src) in totals.iter_mut().zip(counts) {
            *dst += src;
        }
        if let Some(b) = maybe_batch && b.len > 0 {
            out_batches.push(b);
        }
    }
    Ok(Some((out_batches, totals)))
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
        let reservation = Self::charge(len, if truth.is_some() { 1 } else { 2 }, memory)?;
        Some(Self { rows: TruthRows::constant(len, truth), reservation })
    }

    fn map(self, step: impl FnOnce(TruthRows) -> TruthRows) -> Self {
        Self { rows: step(self.rows), reservation: self.reservation }
    }

    fn joined(self, other: &Self, conjunctive: bool, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let Self { rows, mut reservation } = self;
        // The answer gains a bitmap of known rows where only the other side has one.
        if rows.is_definite() && !other.rows.is_definite() {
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

fn scan(len: usize, execution: &ExpressionExecution, test: impl Fn(usize) -> bool) -> Result<Vec<u64>> {
    let pack = |start: usize, end: usize| packed(end - start, |at| test(start + at));
    decided_words(len, pack, || execution.context.check_cancelled())
}

/// The rows whose cell passes `test`. The cells of a word are one slice, so that the loop over them has no other exit.
#[allow(clippy::indexing_slicing, reason = "`decided_words` asks only for ranges below the count that it is given.")]
fn scan_cells<C: Copy>(cells: &[C], execution: &ExpressionExecution, test: impl Fn(C) -> bool) -> Result<Vec<u64>> {
    let pack = |start: usize, end: usize| {
        let cells = &cells[start..end];
        packed(cells.len(), |at| test(cells[at]))
    };
    decided_words(cells.len(), pack, || execution.context.check_cancelled())
}

#[allow(clippy::indexing_slicing, reason = "`decided_words` asks only for ranges below the count that it is given.")]
fn scan_pairs<C: Copy>(
    left: &[C], right: &[C], execution: &ExpressionExecution, test: impl Fn(C, C) -> bool,
) -> Result<Vec<u64>> {
    let pack = |start: usize, end: usize| {
        let count = end - start;
        let (left, right) = (&left[start..][..count], &right[start..][..count]);
        packed(count, |at| test(left[at], right[at]))
    };
    decided_words(left.len(), pack, || execution.context.check_cancelled())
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
            (Value::Timestamp { value: v, unit, timezone: Some(_) }, FlatKind::Timestamp(exp))
                if *unit == exp =>
            {
                Some(Self::Ticks(*v))
            }
            _ => None,
        }
    }
}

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

fn bind_flat_col<'a>(batch: &'a ColumnBatch, index: usize, declared: &LogicalType) -> Option<FlatCol<'a>> {
    let Column::Arrow { array, field, logical } = batch.columns.get(index)? else {
        return None;
    };
    if array.len() != batch.len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
        return None;
    }
    if matches!(without_nullability(declared), LogicalType::Nothing) {
        return None;
    }
    if let Some(logical) = logical
        && matches!(without_nullability(logical), LogicalType::Nothing)
    {
        return None;
    }
    if array.data_type() == &DataType::Null {
        return Some(FlatCol { cells: Cells::Absent, kind: FlatKind::from_logical(declared), nulls: None });
    }
    let kind = FlatKind::from_logical(declared)?;
    if let Some(logical) = logical {
        let col_kind = FlatKind::from_logical(logical)?;
        if col_kind != kind {
            return None;
        }
    }
    let array = array.as_ref();
    let cells = match (kind, array.data_type()) {
        (FlatKind::Int64, DataType::Int64) => Cells::Ticks(values_of::<Int64Type>(array)?),
        (FlatKind::Float64, DataType::Float64) => Cells::Floats(values_of::<Float64Type>(array)?),
        (FlatKind::Bool, DataType::Boolean) => Cells::Bools(array.as_any().downcast_ref()?),
        (FlatKind::Utf8, DataType::Utf8) => Cells::Text(array.as_any().downcast_ref()?),
        (FlatKind::Binary, DataType::Binary) => Cells::Bytes(array.as_any().downcast_ref()?),
        (FlatKind::Timestamp(TimeUnit::Second), DataType::Timestamp(ArrowTimeUnit::Second, Some(_))) => {
            Cells::Ticks(values_of::<TimestampSecondType>(array)?)
        }
        (FlatKind::Timestamp(TimeUnit::Millisecond), DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(_))) => {
            Cells::Ticks(values_of::<TimestampMillisecondType>(array)?)
        }
        (FlatKind::Timestamp(TimeUnit::Microsecond), DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(_))) => {
            Cells::Ticks(values_of::<TimestampMicrosecondType>(array)?)
        }
        (FlatKind::Timestamp(TimeUnit::Nanosecond), DataType::Timestamp(ArrowTimeUnit::Nanosecond, Some(_))) => {
            Cells::Ticks(values_of::<TimestampNanosecondType>(array)?)
        }
        _ => return None,
    };
    Some(FlatCol { cells, kind: Some(kind), nulls: array.nulls().filter(|nulls| nulls.null_count() > 0) })
}

fn bind_plain_nullability_col<'a>(batch: &'a ColumnBatch, index: usize, declared: &LogicalType) -> Option<&'a dyn Array> {
    let Column::Arrow { array, field, logical } = batch.columns.get(index)? else {
        return None;
    };
    if array.len() != batch.len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
        return None;
    }
    if matches!(without_nullability(declared), LogicalType::Nothing) {
        return None;
    }
    if let Some(logical) = logical
        && matches!(without_nullability(logical), LogicalType::Nothing)
    {
        return None;
    }
    // Exclude unions (whose nullness lives inside child legs, not the top-level null buffer).
    if matches!(array.data_type(), DataType::Union(..)) {
        return None;
    }
    // Only allow scalar/primitive/byte/null physical arrays where `array.nulls()` is exact.
    match array.data_type() {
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
        | DataType::Duration(_) => Some(array.as_ref()),
        _ => None,
    }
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
    let len = batch.len;

    match node {
        ProgramNode::Lowered(LoweredNode::Literal { value, .. }) => {
            let truth = match value {
                Value::Bool(b) => Some(*b),
                Value::Null | Value::Undefined => None,
                _ => return Ok(None),
            };
            Ok(FundedTruth::constant(len, truth, memory))
        }
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) => {
            if let ProgramNode::Lowered(LoweredNode::Literal { .. }) = inner.as_ref() {
                try_eval_truth_bits(inner, batch, execution)
            } else {
                Ok(None)
            }
        }
        ProgramNode::Lowered(LoweredNode::Column { index, data_type }) => {
            let Some(col) = bind_flat_col(batch, *index, data_type) else {
                return Ok(None);
            };
            match col.cells {
                Cells::Absent => Ok(FundedTruth::constant(len, None, memory)),
                Cells::Bools(cells) => {
                    let Some(reservation) = FundedTruth::charge(len, 1 + usize::from(col.nulls.is_some()), memory) else {
                        return Ok(None);
                    };
                    let rows = TruthRows::compared(bit_words(cells.values()), presence([col.nulls, None]), len);
                    Ok(Some(FundedTruth { rows, reservation }))
                }
                _ => Ok(None),
            }
        }
        ProgramNode::Lowered(LoweredNode::Unary { op: UnaryOp::Not, input, .. }) => {
            Ok(try_eval_truth_bits(input, batch, execution)?.map(|truth| truth.map(TruthRows::negated)))
        }
        ProgramNode::Lowered(LoweredNode::Unary { op, input, .. }) => {
            // `IS NULL` is `IS UNKNOWN` and `IS NOT NULL` is `IS NOT UNKNOWN` of the operand's presence: a present row is
            // known and an absent one unknown.
            let test = match op {
                UnaryOp::IsNull | UnaryOp::IsUnknown => Definite::IsUnknown,
                UnaryOp::IsNotNull => Definite::IsKnown,
                UnaryOp::IsTrue => Definite::IsTrue,
                UnaryOp::IsFalse => Definite::IsFalse,
                _ => return Ok(None),
            };
            if matches!(op, UnaryOp::IsNull | UnaryOp::IsNotNull) {
                if let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = input.as_ref() {
                    let Some(array) = bind_plain_nullability_col(batch, *index, data_type) else {
                        return Ok(None);
                    };
                    let Some(reservation) = FundedTruth::charge(len, 1, memory) else {
                        return Ok(None);
                    };
                    let there = match array.nulls() {
                        _ if array.data_type() == &DataType::Null => vec![0u64; words_for(len)],
                        Some(nulls) => bit_words(nulls.inner()),
                        None => vec![!0u64; words_for(len)],
                    };
                    let is_there = TruthRows::compared(there, None, len);
                    let rows = if matches!(op, UnaryOp::IsNull) { is_there.negated() } else { is_there };
                    return Ok(Some(FundedTruth { rows, reservation }));
                }
                if let Some(value) = unwrap_literal_or_param(input, execution) {
                    let present = !matches!(value, Value::Null | Value::Undefined);
                    return Ok(FundedTruth::constant(len, present.then_some(true), memory)
                        .map(|truth| truth.map(|rows| rows.tested(test))));
                }
            }
            Ok(try_eval_truth_bits(input, batch, execution)?.map(|truth| truth.map(|rows| rows.tested(test))))
        }
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::And { left, right, .. }))
        | ProgramNode::Lowered(LoweredNode::Binary { op: BinaryOp::And, left, right, .. }) => {
            let Some(lhs) = try_eval_truth_bits(left, batch, execution)? else {
                return Ok(None);
            };
            let Some(rhs) = try_eval_truth_bits(right, batch, execution)? else {
                return Ok(None);
            };
            Ok(lhs.joined(&rhs, true, memory))
        }
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Or { left, right, .. }))
        | ProgramNode::Lowered(LoweredNode::Binary { op: BinaryOp::Or, left, right, .. }) => {
            let Some(lhs) = try_eval_truth_bits(left, batch, execution)? else {
                return Ok(None);
            };
            let Some(rhs) = try_eval_truth_bits(right, batch, execution)? else {
                return Ok(None);
            };
            Ok(lhs.joined(&rhs, false, memory))
        }
        ProgramNode::Lowered(LoweredNode::Binary { op, left, right, .. })
            if matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq
            ) =>
        {
            eval_comparison(*op, left, right, batch, execution)
        }
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::In {
            input,
            values,
            negated,
            ..
        })) => eval_in_set(input, values, *negated, batch, execution),
        _ => Ok(None),
    }
}

/// The orders of present operands that a comparison operator admits. `None` for any other operator.
fn admitted(op: BinaryOp) -> Option<Admits> {
    Some(Admits::of(match op {
        BinaryOp::Eq => Relation::Eq,
        BinaryOp::NotEq => Relation::NotEq,
        BinaryOp::Lt => Relation::Lt,
        BinaryOp::LtEq => Relation::LtEq,
        BinaryOp::Gt => Relation::Gt,
        BinaryOp::GtEq => Relation::GtEq,
        _ => return None,
    }))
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
        admitted(op),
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

/// SQL compares floats by `TotalF64`: `-inf < finite < +inf < NaN`, `-0.0 = +0.0` and all NaNs are equal.
fn float_order(left: f64, right: f64) -> std::cmp::Ordering { TotalF64::new(left).cmp(&TotalF64::new(right)) }

fn eval_col_vs_scalar(
    admits: Admits,
    col: FlatCol<'_>,
    val: &Value,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let memory = execution.context.memory();
    if matches!(col.cells, Cells::Absent) && !compares_with_absent(val, col.kind) {
        return Ok(None);
    }
    if matches!(val, Value::Null | Value::Undefined) || matches!(col.cells, Cells::Absent) {
        return Ok(FundedTruth::constant(len, None, memory));
    }
    let Some(literal) = col.kind.and_then(|kind| FlatScalar::from_value(val, kind)) else {
        return Ok(None);
    };
    let Some(reservation) = FundedTruth::charge(len, 1 + usize::from(col.nulls.is_some()), memory) else {
        return Ok(None);
    };
    let matched = match (col.cells, literal) {
        (Cells::Ticks(cells), FlatScalar::Ticks(literal)) => {
            scan_cells(cells, execution, |cell| admits.admits(cell.cmp(&literal).into()))?
        }
        (Cells::Floats(cells), FlatScalar::Float(literal)) => {
            scan_cells(cells, execution, |cell| admits.admits(float_order(cell, literal).into()))?
        }
        (Cells::Bools(cells), FlatScalar::Bool(literal)) => {
            let on = |value: bool| admits.admits(value.cmp(&literal).into());
            chosen(bit_words(cells.values()), on(true), on(false))
        }
        (Cells::Text(cells), FlatScalar::Text(literal)) => {
            scan(len, execution, |row| admits.admits(cells.value(row).as_bytes().cmp(literal.as_bytes()).into()))?
        }
        (Cells::Bytes(cells), FlatScalar::Bytes(literal)) => {
            scan(len, execution, |row| admits.admits(cells.value(row).cmp(literal).into()))?
        }
        _ => return Ok(None),
    };
    Ok(Some(FundedTruth { rows: TruthRows::compared(matched, presence([col.nulls, None]), len), reservation }))
}

fn eval_col_vs_col(
    admits: Admits,
    left: FlatCol<'_>,
    right: FlatCol<'_>,
    len: usize,
    execution: &ExpressionExecution,
) -> Result<Option<FundedTruth>> {
    let memory = execution.context.memory();
    if let (Some(left), Some(right)) = (left.kind, right.kind)
        && left != right
    {
        return Ok(None);
    }
    if matches!(left.cells, Cells::Absent) || matches!(right.cells, Cells::Absent) {
        return Ok(FundedTruth::constant(len, None, memory));
    }
    // The null rows of the right side, and its booleans, are words of their own while they are read.
    let bitmaps = 1
        + usize::from(left.nulls.is_some())
        + usize::from(right.nulls.is_some())
        + usize::from(matches!(right.cells, Cells::Bools(_)));
    let Some(reservation) = FundedTruth::charge(len, bitmaps, memory) else {
        return Ok(None);
    };
    let matched = match (left.cells, right.cells) {
        (Cells::Ticks(left), Cells::Ticks(right)) => {
            scan_pairs(left, right, execution, |left, right| admits.admits(left.cmp(&right).into()))?
        }
        (Cells::Floats(left), Cells::Floats(right)) => {
            scan_pairs(left, right, execution, |left, right| admits.admits(float_order(left, right).into()))?
        }
        (Cells::Bools(left), Cells::Bools(right)) => {
            admits.bools(bit_words(left.values()), &bit_words(right.values()))
        }
        (Cells::Text(left), Cells::Text(right)) => scan(len, execution, |row| {
            admits.admits(left.value(row).as_bytes().cmp(right.value(row).as_bytes()).into())
        })?,
        (Cells::Bytes(left), Cells::Bytes(right)) => {
            scan(len, execution, |row| admits.admits(left.value(row).cmp(right.value(row)).into()))?
        }
        _ => return Ok(None),
    };
    Ok(Some(FundedTruth {
        rows: TruthRows::compared(matched, presence([left.nulls, right.nulls]), len),
        reservation,
    }))
}

/// The present values of an `IN` list: walked while they are few, hashed when they are many.
enum Members<T> {
    Few(Vec<T>),
    Many { set: HashSet<T>, _charge: Arc<MemoryReservation> },
}

impl<T: Eq + Hash> Members<T> {
    fn collect(values: impl Iterator<Item = T>, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let values: Vec<T> = values.collect();
        if values.len() <= 8 {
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
            Self::Few(values) => scan_cells(cells, execution, |cell| values.contains(&read(cell))),
            Self::Many { set, .. } => scan_cells(cells, execution, |cell| set.contains(&read(cell))),
        }
    }
}

/// The bits every float SQL calls equal to `value` shares.
fn equality_bits(value: f64) -> u64 { TotalF64::new(value).get().to_bits() }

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
    let Some(listed) = values
        .iter()
        .map(|candidate| unwrap_literal_or_param(candidate, execution))
        .collect::<Option<Vec<Value>>>()
    else {
        return Ok(None);
    };

    if let Cells::Absent = col.cells {
        if !listed.iter().all(|value| compares_with_absent(value, col.kind)) {
            return Ok(None);
        }
        return Ok(FundedTruth::constant(len, None, memory));
    }

    let Some(kind) = col.kind else { return Ok(None); };
    let Some(members) = listed
        .iter()
        .map(|value| FlatScalar::from_value(value, kind))
        .collect::<Option<Vec<FlatScalar<'_>>>>()
    else {
        return Ok(None);
    };
    let absent = members.iter().any(|member| matches!(member, FlatScalar::Null));
    let bitmaps = 1 + usize::from(absent || col.nulls.is_some());
    let Some(reservation) = FundedTruth::charge(len, bitmaps, memory) else {
        return Ok(None);
    };

    // Every member that is not null has the column's kind, so each selection below drops the nulls alone.
    let members = members.into_iter();
    let matched = match col.cells {
        Cells::Absent => return Ok(None),
        Cells::Ticks(cells) => {
            let ticks = members.filter_map(|member| match member { FlatScalar::Ticks(v) => Some(v), _ => None });
            let Some(set) = Members::collect(ticks, memory) else { return Ok(None); };
            set.scan(cells, execution, |cell| cell)?
        }
        Cells::Floats(cells) => {
            let bits = members
                .filter_map(|member| match member { FlatScalar::Float(v) => Some(equality_bits(v)), _ => None });
            let Some(set) = Members::collect(bits, memory) else { return Ok(None); };
            set.scan(cells, execution, equality_bits)?
        }
        Cells::Bools(cells) => {
            let (mut on_true, mut on_false) = (false, false);
            for member in members {
                if let FlatScalar::Bool(value) = member {
                    if value { on_true = true } else { on_false = true }
                }
            }
            chosen(bit_words(cells.values()), on_true, on_false)
        }
        Cells::Text(cells) => {
            let texts = members.filter_map(|member| match member { FlatScalar::Text(v) => Some(v), _ => None });
            let Some(set) = Members::collect(texts, memory) else { return Ok(None); };
            scan(len, execution, |row| set.contains(&cells.value(row)))?
        }
        Cells::Bytes(cells) => {
            let bytes = members.filter_map(|member| match member { FlatScalar::Bytes(v) => Some(v), _ => None });
            let Some(set) = Members::collect(bytes, memory) else { return Ok(None); };
            scan(len, execution, |row| set.contains(&cells.value(row)))?
        }
    };
    let rows = TruthRows::within(matched, presence([col.nulls, None]), absent, len);
    Ok(Some(FundedTruth { rows: if negated { rows.negated() } else { rows }, reservation }))
}
