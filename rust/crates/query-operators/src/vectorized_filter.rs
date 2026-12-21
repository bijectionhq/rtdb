//! Direct columnar Arrow filter evaluation over `rtdb_eval::Program` trees.
//!
//! Evaluates common SQL predicates (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IS NULL`,
//! `IS NOT NULL`, `IS TRUE`, `IS FALSE`, `IS UNKNOWN`, `AND`, `OR`, `NOT`, `IN`,
//! `NOT IN`) directly on Arrow `ColumnBatch` primitive/byte arrays using 64-bit
//! word-parallel Kleene three-valued logic bitmasks, with zero per-row `Value`
//! boxing. Any unsupported expression, coercion, or column layout returns
//! `Ok(None)` so the caller falls back cleanly to `rtdb_eval::ProgramRun`.

use std::collections::HashSet;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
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
    value::Value,
};

use crate::expression_execution::{ExpressionExecution, ExpressionInputs};
use crate::morsel::{
    MorselConfig, run_morsels_ordered, slice_arrow_batch_for_filter, slice_arrow_batch_readonly,
};
use crate::reduction::without_nullability;

/// Evaluates `program` over `batch` directly on Arrow column arrays using the
/// execution context's [`MorselConfig`], returning a funded [`PredicateSelection`]
/// when the entire predicate is supported.
/// Returns `Ok(None)` to fall back to `rtdb_eval::ProgramRun`.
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
        |_, range, aborted| {
            let Some(view) = slice_arrow_batch_readonly(batch, range.clone(), memory)? else {
                aborted.store(true, Ordering::Release);
                return Ok(None);
            };
            let Some(mut truth) = try_eval_truth_bits(program.root(), &view, execution)? else {
                aborted.store(true, Ordering::Release);
                return Ok(None);
            };
            mask_trailing_bits(&mut truth.values, truth.len);
            Ok(Some((truth.values, truth.len, truth._reservation)))
        },
    )?;

    if morsels.iter().any(Option::is_none) {
        return Ok(None);
    }
    let Some(reservation) = memory.try_reserve(PredicateSelection::bitmap_bound(batch.len)) else {
        return Ok(None);
    };
    let mut words = vec![0u64; TruthBits::words(batch.len)];
    for (range, morsel) in ranges.iter().zip(morsels) {
        let (m_words, m_len, _res) = morsel.expect("verified all morsels succeeded");
        copy_bits_at(&mut words, range.start, &m_words, m_len);
    }
    mask_trailing_bits(&mut words, batch.len);
    let count: usize = words.iter().map(|w| w.count_ones() as usize).sum();
    let buffer = Buffer::from_vec(words);
    let booleans = BooleanArray::new(BooleanBuffer::new(buffer, 0, batch.len), None);
    PredicateSelection::settled(booleans, count, reservation).map(Some)
}

fn try_eval_predicate_selection_serial(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<PredicateSelection>> {
    execution.context.check_cancelled()?;
    let Some(truth) = try_eval_truth_bits(program.root(), batch, execution)? else {
        return Ok(None);
    };
    // Buffer::from_vec moves the same words. Retire validity and transfer their
    // existing charge before exposing any selection to the caller.
    let TruthBits { values: mut words, valid, len, _reservation: mut reservation } = truth;
    drop(valid);
    let lease = Arc::get_mut(&mut reservation).expect("Truth words own their reservation");
    let bound = PredicateSelection::bitmap_bound(len);
    if bound > lease.bytes() && let Err(error) = lease.grow_to(bound) {
        if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) {
            return Ok(None);
        }
        return Err(error);
    }
    mask_trailing_bits(&mut words, len);
    let count: usize = words.iter().map(|w| w.count_ones() as usize).sum();
    let buffer = Buffer::from_vec(words);
    let booleans = BooleanArray::new(BooleanBuffer::new(buffer, 0, len), None);
    PredicateSelection::settled(booleans, count, reservation).map(Some)
}

/// Evaluates `program` over `batch` directly on Arrow column arrays using the
/// execution context's [`MorselConfig`], returning three-valued SQL truth per
/// row when the entire predicate is supported.
/// Returns `Ok(None)` to fall back to `rtdb_eval::ProgramRun`.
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
        |_, range, aborted| {
            let Some(view) = slice_arrow_batch_readonly(batch, range.clone(), memory)? else {
                aborted.store(true, Ordering::Release);
                return Ok(None);
            };
            let Some(truth) = try_eval_truth_bits(program.root(), &view, execution)? else {
                aborted.store(true, Ordering::Release);
                return Ok(None);
            };
            Ok(Some(truth_bits_to_vec(&truth)))
        },
    )?;

    if morsels.iter().any(Option::is_none) {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(batch.len);
    for morsel in morsels {
        out.extend(morsel.expect("verified all morsels succeeded"));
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
    Ok(Some(truth_bits_to_vec(&truth)))
}

fn truth_bits_to_vec(truth: &TruthBits) -> Vec<Option<bool>> {
    let mut out = Vec::with_capacity(truth.len);
    match &truth.valid {
        None => {
            for row in 0..truth.len {
                out.push(Some(get_bit(&truth.values, row)));
            }
        }
        Some(valid) => {
            for row in 0..truth.len {
                if get_bit(valid, row) {
                    out.push(Some(get_bit(&truth.values, row)));
                } else {
                    out.push(None);
                }
            }
        }
    }
    out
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
///   worker threads are spawned in those cases).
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
        |_, range, aborted| -> Result<Option<(Option<ColumnBatch>, Vec<usize>)>> {
            let Some(mut current) = slice_arrow_batch_for_filter(batch, range.clone(), memory)? else {
                aborted.store(true, Ordering::Release);
                return Ok(None);
            };
            let mut stage_counts = vec![0usize; stage_count];
            let mut pass_through = true;
            for (stage_idx, program) in programs.iter().enumerate() {
                let Some(selection) = try_eval_predicate_selection_serial(program, &current, execution)? else {
                    aborted.store(true, Ordering::Release);
                    return Ok(None);
                };
                let kept = selection.count();
                stage_counts[stage_idx] = kept;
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

    if morsel_results.iter().any(Option::is_none) {
        return Ok(None);
    }

    let mut out_batches = Vec::new();
    let mut totals = vec![0usize; stage_count];
    for result in morsel_results {
        let (maybe_batch, counts) = result.expect("verified all morsels succeeded");
        for (dst, src) in totals.iter_mut().zip(counts) {
            *dst += src;
        }
        if let Some(b) = maybe_batch && b.len > 0 {
            out_batches.push(b);
        }
    }
    Ok(Some((out_batches, totals)))
}

#[inline]
fn copy_bits_at(dst: &mut [u64], bit_offset: usize, src: &[u64], src_len: usize) {
    if src_len == 0 {
        return;
    }
    let word_offset = bit_offset >> 6;
    let bit_shift = bit_offset & 63;
    let src_words = src_len.div_ceil(64);
    if bit_shift == 0 {
        dst[word_offset..word_offset + src_words].copy_from_slice(&src[..src_words]);
    } else {
        let inv_shift = 64 - bit_shift;
        for (i, &w) in src[..src_words].iter().enumerate() {
            dst[word_offset + i] |= w << bit_shift;
            let hi = w >> inv_shift;
            if hi != 0 {
                dst[word_offset + i + 1] |= hi;
            }
        }
    }
}

/// Word-parallel three-valued SQL truth vector.
///
/// Invariant: for every row `i < len`, if `valid` is `Some(v)` and bit `i` of `v`
/// is 0 (NULL), then bit `i` of `values` is also 0. Trailing bits `>= len` are 0.
struct TruthBits {
    values: Vec<u64>,
    valid: Option<Vec<u64>>,
    len: usize,
    _reservation: Arc<MemoryReservation>,
}

impl TruthBits {
    fn words(len: usize) -> usize {
        len.div_ceil(64)
    }

    fn alloc(len: usize, with_valid: bool, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let words = Self::words(len);
        let buffers = if with_valid { 2 } else { 1 };
        let bytes = words.checked_mul(size_of::<u64>())?.checked_mul(buffers)?;
        let reservation = memory.try_reserve(bytes)?;
        let values = vec![0u64; words];
        let valid = with_valid.then(|| vec![0u64; words]);
        Some(Self { values, valid, len, _reservation: reservation })
    }

    fn constant(len: usize, truth: Option<bool>, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let words = Self::words(len);
        let (fill_val, with_valid) = match truth {
            Some(true) => (!0u64, false),
            Some(false) => (0u64, false),
            None => (0u64, true),
        };
        let mut bits = Self::alloc(len, with_valid, memory)?;
        if fill_val != 0 {
            bits.values.fill(fill_val);
            mask_trailing_bits(&mut bits.values, len);
        }
        // When `truth == None`, `valid` is already all-zeros and `values` is all-zeros.
        let _ = words;
        Some(bits)
    }

    fn from_bool_array(array: &BooleanArray, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let len = array.len();
        let has_nulls = array.null_count() > 0;
        let mut bits = Self::alloc(len, has_nulls, memory)?;
        copy_boolean_buffer_to_words(array.values(), &mut bits.values);
        if let Some(valid) = &mut bits.valid {
            if let Some(nulls) = array.nulls() {
                copy_boolean_buffer_to_words(nulls.inner(), valid);
                for (v, &m) in bits.values.iter_mut().zip(valid.iter()) {
                    *v &= m;
                }
            }
            mask_trailing_bits(valid, len);
        }
        mask_trailing_bits(&mut bits.values, len);
        Some(bits)
    }

    fn not_in_place(&mut self) {
        match &self.valid {
            None => {
                for v in &mut self.values {
                    *v = !*v;
                }
            }
            Some(valid) => {
                for (v, &m) in self.values.iter_mut().zip(valid.iter()) {
                    *v = m & !*v;
                }
            }
        }
        mask_trailing_bits(&mut self.values, self.len);
    }

    /// Kleene three-valued AND: `self = self AND other`.
    fn and_in_place(&mut self, other: &Self, memory: &Arc<MemoryBudget>) -> Option<()> {
        debug_assert_eq!(self.len, other.len);
        match (&mut self.valid, &other.valid) {
            (None, None) => {
                for (a, &b) in self.values.iter_mut().zip(other.values.iter()) {
                    *a &= b;
                }
            }
            (Some(m1), None) => {
                for ((v1, m1), &v2) in self.values.iter_mut().zip(m1.iter_mut()).zip(other.values.iter()) {
                    let is_true = (*m1 & *v1) & v2;
                    let is_false = (*m1 & !*v1) | !v2;
                    *m1 = is_true | is_false;
                    *v1 = is_true;
                }
                mask_trailing_bits(m1, self.len);
            }
            (None, Some(m2)) => {
                let words = Self::words(self.len);
                let bytes = words.checked_mul(size_of::<u64>())?.checked_mul(2)?;
                let reservation = memory.try_reserve(bytes)?;
                let mut m_out = vec![0u64; words];
                for ((v1, mo), (&v2, &m2)) in self
                    .values
                    .iter_mut()
                    .zip(m_out.iter_mut())
                    .zip(other.values.iter().zip(m2.iter()))
                {
                    let is_true = *v1 & (m2 & v2);
                    let is_false = !*v1 | (m2 & !v2);
                    *mo = is_true | is_false;
                    *v1 = is_true;
                }
                mask_trailing_bits(&mut m_out, self.len);
                self.valid = Some(m_out);
                self._reservation = reservation;
            }
            (Some(m1), Some(m2)) => {
                for ((v1, m1), (&v2, &m2)) in self
                    .values
                    .iter_mut()
                    .zip(m1.iter_mut())
                    .zip(other.values.iter().zip(m2.iter()))
                {
                    let is_true = (*m1 & *v1) & (m2 & v2);
                    let is_false = (*m1 & !*v1) | (m2 & !v2);
                    *m1 = is_true | is_false;
                    *v1 = is_true;
                }
                mask_trailing_bits(m1, self.len);
            }
        }
        mask_trailing_bits(&mut self.values, self.len);
        Some(())
    }

    /// Kleene three-valued OR: `self = self OR other`.
    fn or_in_place(&mut self, other: &Self, memory: &Arc<MemoryBudget>) -> Option<()> {
        debug_assert_eq!(self.len, other.len);
        match (&mut self.valid, &other.valid) {
            (None, None) => {
                for (a, &b) in self.values.iter_mut().zip(other.values.iter()) {
                    *a |= b;
                }
            }
            (Some(m1), None) => {
                for ((v1, m1), &v2) in self.values.iter_mut().zip(m1.iter_mut()).zip(other.values.iter()) {
                    let is_true = (*m1 & *v1) | v2;
                    let is_false = (*m1 & !*v1) & !v2;
                    *m1 = is_true | is_false;
                    *v1 = is_true;
                }
                mask_trailing_bits(m1, self.len);
            }
            (None, Some(m2)) => {
                let words = Self::words(self.len);
                let bytes = words.checked_mul(size_of::<u64>())?.checked_mul(2)?;
                let reservation = memory.try_reserve(bytes)?;
                let mut m_out = vec![0u64; words];
                for ((v1, mo), (&v2, &m2)) in self
                    .values
                    .iter_mut()
                    .zip(m_out.iter_mut())
                    .zip(other.values.iter().zip(m2.iter()))
                {
                    let is_true = *v1 | (m2 & v2);
                    let is_false = !*v1 & (m2 & !v2);
                    *mo = is_true | is_false;
                    *v1 = is_true;
                }
                mask_trailing_bits(&mut m_out, self.len);
                self.valid = Some(m_out);
                self._reservation = reservation;
            }
            (Some(m1), Some(m2)) => {
                for ((v1, m1), (&v2, &m2)) in self
                    .values
                    .iter_mut()
                    .zip(m1.iter_mut())
                    .zip(other.values.iter().zip(m2.iter()))
                {
                    let is_true = (*m1 & *v1) | (m2 & v2);
                    let is_false = (*m1 & !*v1) & (m2 & !v2);
                    *m1 = is_true | is_false;
                    *v1 = is_true;
                }
                mask_trailing_bits(m1, self.len);
            }
        }
        mask_trailing_bits(&mut self.values, self.len);
        Some(())
    }

    fn collapse_to_definite(&mut self, mode: DefiniteTest) {
        match (&self.valid, mode) {
            (None, DefiniteTest::IsTrue) => {}
            (None, DefiniteTest::IsFalse) => {
                for v in &mut self.values {
                    *v = !*v;
                }
            }
            (None, DefiniteTest::IsNull) => {
                self.values.fill(0);
            }
            (None, DefiniteTest::IsNotNull) => {
                self.values.fill(!0u64);
            }
            (Some(valid), DefiniteTest::IsTrue) => {
                for (v, &m) in self.values.iter_mut().zip(valid.iter()) {
                    *v &= m;
                }
                self.valid = None;
            }
            (Some(valid), DefiniteTest::IsFalse) => {
                for (v, &m) in self.values.iter_mut().zip(valid.iter()) {
                    *v = m & !*v;
                }
                self.valid = None;
            }
            (Some(valid), DefiniteTest::IsNull) => {
                for (v, &m) in self.values.iter_mut().zip(valid.iter()) {
                    *v = !m;
                }
                self.valid = None;
            }
            (Some(valid), DefiniteTest::IsNotNull) => {
                self.values.copy_from_slice(valid);
                self.valid = None;
            }
        }
        mask_trailing_bits(&mut self.values, self.len);
    }
}

#[derive(Clone, Copy)]
enum DefiniteTest {
    IsTrue,
    IsFalse,
    IsNull,
    IsNotNull,
}

#[inline]
fn mask_trailing_bits(words: &mut [u64], len: usize) {
    let rem = len & 63;
    if rem != 0 && let Some(last) = words.last_mut() {
        *last &= (1u64 << rem) - 1;
    }
}

#[inline]
fn get_bit(words: &[u64], row: usize) -> bool {
    (words[row >> 6] >> (row & 63)) & 1 != 0
}

#[inline]
fn set_bit(words: &mut [u64], row: usize) {
    words[row >> 6] |= 1u64 << (row & 63);
}

fn copy_boolean_buffer_to_words(buf: &BooleanBuffer, words: &mut [u64]) {
    let len = buf.len();
    if len == 0 {
        return;
    }
    let chunks = buf.bit_chunks();
    let full = chunks.iter().len();
    for (dst, src) in words.iter_mut().zip(chunks.iter()) {
        *dst = src;
    }
    if chunks.remainder_len() > 0 && full < words.len() {
        words[full] = chunks.remainder_bits();
    }
    mask_trailing_bits(words, len);
}

fn copy_nulls_to_words(nulls: Option<&NullBuffer>, len: usize, valid: &mut [u64]) {
    match nulls {
        Some(nulls) => copy_boolean_buffer_to_words(nulls.inner(), valid),
        None => {
            valid.fill(!0u64);
            mask_trailing_bits(valid, len);
        }
    }
}

/// Supported flat Arrow column types for direct vectorized predicate evaluation.
#[derive(Clone, Copy)]
enum FlatCol<'a> {
    Null,
    Int64(&'a Int64Array),
    Float64(&'a Float64Array),
    Bool(&'a BooleanArray),
    Utf8(&'a StringArray),
    Binary(&'a BinaryArray),
    TimestampSecond(&'a TimestampSecondArray),
    TimestampMillisecond(&'a TimestampMillisecondArray),
    TimestampMicrosecond(&'a TimestampMicrosecondArray),
    TimestampNanosecond(&'a TimestampNanosecondArray),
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

#[derive(Clone)]
enum FlatScalar {
    Null,
    Int64(i64),
    Float64(f64),
    Bool(bool),
    Utf8(String),
    Binary(Vec<u8>),
    Timestamp(i64, TimeUnit),
}

impl FlatScalar {
    fn from_value(value: &Value, expected: FlatKind) -> Option<Self> {
        match (value, expected) {
            (Value::Null | Value::Undefined, _) => Some(Self::Null),
            (Value::I64(v), FlatKind::Int64) => Some(Self::Int64(*v)),
            (Value::F64(v), FlatKind::Float64) => Some(Self::Float64(*v)),
            (Value::Bool(v), FlatKind::Bool) => Some(Self::Bool(*v)),
            (Value::Utf8(v), FlatKind::Utf8) => Some(Self::Utf8(v.clone())),
            (Value::Binary(v), FlatKind::Binary) => Some(Self::Binary(v.clone())),
            (Value::Timestamp { value: v, unit, timezone: Some(_) }, FlatKind::Timestamp(exp))
                if *unit == exp =>
            {
                Some(Self::Timestamp(*v, *unit))
            }
            _ => None,
        }
    }
}

fn bind_flat_col<'a>(
    batch: &'a ColumnBatch,
    index: usize,
    declared: &LogicalType,
) -> Option<(FlatCol<'a>, Option<FlatKind>)> {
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
        let kind = FlatKind::from_logical(declared);
        return Some((FlatCol::Null, kind));
    }
    let kind = FlatKind::from_logical(declared)?;
    if let Some(logical) = logical {
        let col_kind = FlatKind::from_logical(logical)?;
        if col_kind != kind {
            return None;
        }
    }
    let col = match (kind, array.data_type()) {
        (FlatKind::Int64, DataType::Int64) => FlatCol::Int64(array.as_any().downcast_ref()?),
        (FlatKind::Float64, DataType::Float64) => FlatCol::Float64(array.as_any().downcast_ref()?),
        (FlatKind::Bool, DataType::Boolean) => FlatCol::Bool(array.as_any().downcast_ref()?),
        (FlatKind::Utf8, DataType::Utf8) => FlatCol::Utf8(array.as_any().downcast_ref()?),
        (FlatKind::Binary, DataType::Binary) => FlatCol::Binary(array.as_any().downcast_ref()?),
        (FlatKind::Timestamp(TimeUnit::Second), DataType::Timestamp(ArrowTimeUnit::Second, Some(_))) => {
            FlatCol::TimestampSecond(array.as_any().downcast_ref()?)
        }
        (FlatKind::Timestamp(TimeUnit::Millisecond), DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(_))) => {
            FlatCol::TimestampMillisecond(array.as_any().downcast_ref()?)
        }
        (FlatKind::Timestamp(TimeUnit::Microsecond), DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(_))) => {
            FlatCol::TimestampMicrosecond(array.as_any().downcast_ref()?)
        }
        (FlatKind::Timestamp(TimeUnit::Nanosecond), DataType::Timestamp(ArrowTimeUnit::Nanosecond, Some(_))) => {
            FlatCol::TimestampNanosecond(array.as_any().downcast_ref()?)
        }
        _ => return None,
    };
    Some((col, Some(kind)))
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
    Col(FlatCol<'a>, Option<FlatKind>),
    Val(Value),
}

fn bind_operand<'a>(
    node: &ProgramNode,
    batch: &'a ColumnBatch,
    execution: &ExpressionExecution,
) -> Option<Operand<'a>> {
    if let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = node {
        let (col, kind) = bind_flat_col(batch, *index, data_type)?;
        return Some(Operand::Col(col, kind));
    }
    unwrap_literal_or_param(node, execution).map(Operand::Val)
}

fn try_eval_truth_bits(
    node: &ProgramNode,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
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
            Ok(TruthBits::constant(len, truth, memory))
        }
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) => {
            if let ProgramNode::Lowered(LoweredNode::Literal { .. }) = inner.as_ref() {
                try_eval_truth_bits(inner, batch, execution)
            } else {
                Ok(None)
            }
        }
        ProgramNode::Lowered(LoweredNode::Column { index, data_type }) => {
            let Some((col, _)) = bind_flat_col(batch, *index, data_type) else {
                return Ok(None);
            };
            match col {
                FlatCol::Null => Ok(TruthBits::constant(len, None, memory)),
                FlatCol::Bool(arr) => Ok(TruthBits::from_bool_array(arr, memory)),
                _ => Ok(None),
            }
        }
        ProgramNode::Lowered(LoweredNode::Unary { op, input, .. }) => match op {
            UnaryOp::Not => {
                let Some(mut inner) = try_eval_truth_bits(input, batch, execution)? else {
                    return Ok(None);
                };
                inner.not_in_place();
                Ok(Some(inner))
            }
            UnaryOp::IsNull | UnaryOp::IsNotNull => {
                let want_null = matches!(op, UnaryOp::IsNull);
                if let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = input.as_ref() {
                    let Some(array) = bind_plain_nullability_col(batch, *index, data_type) else {
                        return Ok(None);
                    };
                    if array.data_type() == &DataType::Null {
                        return Ok(TruthBits::constant(len, Some(want_null), memory));
                    }
                    let Some(mut bits) = TruthBits::alloc(len, false, memory) else {
                        return Ok(None);
                    };
                    copy_nulls_to_words(array.nulls(), len, &mut bits.values);
                    if want_null {
                        for v in &mut bits.values {
                            *v = !*v;
                        }
                        mask_trailing_bits(&mut bits.values, len);
                    }
                    return Ok(Some(bits));
                }
                if let Some(value) = unwrap_literal_or_param(input, execution) {
                    let is_null = matches!(value, Value::Null | Value::Undefined);
                    return Ok(TruthBits::constant(len, Some(is_null == want_null), memory));
                }
                let Some(mut inner) = try_eval_truth_bits(input, batch, execution)? else {
                    return Ok(None);
                };
                inner.collapse_to_definite(if want_null {
                    DefiniteTest::IsNull
                } else {
                    DefiniteTest::IsNotNull
                });
                Ok(Some(inner))
            }
            UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsUnknown => {
                let Some(mut inner) = try_eval_truth_bits(input, batch, execution)? else {
                    return Ok(None);
                };
                inner.collapse_to_definite(match op {
                    UnaryOp::IsTrue => DefiniteTest::IsTrue,
                    UnaryOp::IsFalse => DefiniteTest::IsFalse,
                    UnaryOp::IsUnknown => DefiniteTest::IsNull,
                    _ => unreachable!(),
                });
                Ok(Some(inner))
            }
            _ => Ok(None),
        },
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::And { left, right, .. }))
        | ProgramNode::Lowered(LoweredNode::Binary { op: BinaryOp::And, left, right, .. }) => {
            let Some(mut lhs) = try_eval_truth_bits(left, batch, execution)? else {
                return Ok(None);
            };
            let Some(rhs) = try_eval_truth_bits(right, batch, execution)? else {
                return Ok(None);
            };
            if lhs.and_in_place(&rhs, memory).is_none() {
                return Ok(None);
            }
            Ok(Some(lhs))
        }
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Or { left, right, .. }))
        | ProgramNode::Lowered(LoweredNode::Binary { op: BinaryOp::Or, left, right, .. }) => {
            let Some(mut lhs) = try_eval_truth_bits(left, batch, execution)? else {
                return Ok(None);
            };
            let Some(rhs) = try_eval_truth_bits(right, batch, execution)? else {
                return Ok(None);
            };
            if lhs.or_in_place(&rhs, memory).is_none() {
                return Ok(None);
            }
            Ok(Some(lhs))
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

fn flip_cmp(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::NotEq => BinaryOp::NotEq,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        other => other,
    }
}

fn eval_comparison(
    op: BinaryOp,
    left: &ProgramNode,
    right: &ProgramNode,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let memory = execution.context.memory();
    let len = batch.len;
    let (Some(lhs), Some(rhs)) = (
        bind_operand(left, batch, execution),
        bind_operand(right, batch, execution),
    ) else {
        return Ok(None);
    };

    match (lhs, rhs) {
        (Operand::Col(col, kind), Operand::Val(val)) => {
            eval_col_vs_scalar(op, col, kind, &val, len, memory, execution)
        }
        (Operand::Val(val), Operand::Col(col, kind)) => {
            eval_col_vs_scalar(flip_cmp(op), col, kind, &val, len, memory, execution)
        }
        (Operand::Col(lcol, lkind), Operand::Col(rcol, rkind)) => {
            eval_col_vs_col(op, lcol, lkind, rcol, rkind, len, memory, execution)
        }
        (Operand::Val(_), Operand::Val(_)) => Ok(None),
    }
}

fn eval_col_vs_scalar(
    op: BinaryOp,
    col: FlatCol<'_>,
    kind: Option<FlatKind>,
    val: &Value,
    len: usize,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    if matches!(val, Value::Null | Value::Undefined) || matches!(col, FlatCol::Null) {
        // Validate that the comparison isn't between incompatible types by requiring kind match
        // when non-null literal is compared against Null column.
        if let FlatCol::Null = col
            && !matches!(val, Value::Null | Value::Undefined)
        {
            // Check literal type is one of the plain comparable scalars; otherwise let ProgramRun validate.
            let supported = matches!(
                val,
                Value::I64(_)
                    | Value::F64(_)
                    | Value::Bool(_)
                    | Value::Utf8(_)
                    | Value::Binary(_)
                    | Value::Timestamp { timezone: Some(_), .. }
            );
            if !supported {
                return Ok(None);
            }
            if let Some(k) = kind
                && FlatScalar::from_value(val, k).is_none()
            {
                return Ok(None);
            }
        }
        return Ok(TruthBits::constant(len, None, memory));
    }

    let Some(kind) = kind else { return Ok(None); };
    let Some(scalar) = FlatScalar::from_value(val, kind) else {
        return Ok(None);
    };

    match (col, scalar) {
        (FlatCol::Int64(arr), FlatScalar::Int64(lit)) => {
            eval_i64_scalar(op, arr.values(), arr.nulls(), lit, memory, execution)
        }
        (FlatCol::TimestampSecond(arr), FlatScalar::Timestamp(lit, TimeUnit::Second)) => {
            eval_i64_scalar(op, arr.values(), arr.nulls(), lit, memory, execution)
        }
        (FlatCol::TimestampMillisecond(arr), FlatScalar::Timestamp(lit, TimeUnit::Millisecond)) => {
            eval_i64_scalar(op, arr.values(), arr.nulls(), lit, memory, execution)
        }
        (FlatCol::TimestampMicrosecond(arr), FlatScalar::Timestamp(lit, TimeUnit::Microsecond)) => {
            eval_i64_scalar(op, arr.values(), arr.nulls(), lit, memory, execution)
        }
        (FlatCol::TimestampNanosecond(arr), FlatScalar::Timestamp(lit, TimeUnit::Nanosecond)) => {
            eval_i64_scalar(op, arr.values(), arr.nulls(), lit, memory, execution)
        }
        (FlatCol::Float64(arr), FlatScalar::Float64(lit)) => {
            eval_f64_scalar(op, arr.values(), arr.nulls(), lit, memory, execution)
        }
        (FlatCol::Bool(arr), FlatScalar::Bool(lit)) => {
            eval_bool_scalar(op, arr, lit, memory)
        }
        (FlatCol::Utf8(arr), FlatScalar::Utf8(lit)) => {
            eval_utf8_scalar(op, arr, lit.as_str(), memory, execution)
        }
        (FlatCol::Binary(arr), FlatScalar::Binary(lit)) => {
            eval_binary_scalar(op, arr, lit.as_slice(), memory, execution)
        }
        _ => Ok(None),
    }
}

fn eval_i64_scalar(
    op: BinaryOp,
    values: &[i64],
    nulls: Option<&NullBuffer>,
    lit: i64,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = values.len();
    let has_nulls = nulls.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };

    macro_rules! scan_chunks {
        ($pred:expr) => {{
            let mut word_idx = 0usize;
            for chunk in values.chunks(64) {
                if word_idx & 15 == 0 {
                    execution.context.check_cancelled()?;
                }
                let mut w = 0u64;
                let pred = $pred;
                for (bit, &v) in chunk.iter().enumerate() {
                    if pred(v) {
                        w |= 1u64 << bit;
                    }
                }
                bits.values[word_idx] = w;
                word_idx += 1;
            }
        }};
    }

    match op {
        BinaryOp::Eq => scan_chunks!(|v: i64| v == lit),
        BinaryOp::NotEq => scan_chunks!(|v: i64| v != lit),
        BinaryOp::Lt => scan_chunks!(|v: i64| v < lit),
        BinaryOp::LtEq => scan_chunks!(|v: i64| v <= lit),
        BinaryOp::Gt => scan_chunks!(|v: i64| v > lit),
        BinaryOp::GtEq => scan_chunks!(|v: i64| v >= lit),
        _ => return Ok(None),
    }

    apply_single_nulls(&mut bits, nulls);
    Ok(Some(bits))
}

fn eval_f64_scalar(
    op: BinaryOp,
    values: &[f64],
    nulls: Option<&NullBuffer>,
    lit: f64,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = values.len();
    let has_nulls = nulls.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };

    macro_rules! scan_chunks {
        ($pred:expr) => {{
            let mut word_idx = 0usize;
            for chunk in values.chunks(64) {
                if word_idx & 15 == 0 {
                    execution.context.check_cancelled()?;
                }
                let mut w = 0u64;
                let pred = $pred;
                for (bit, &v) in chunk.iter().enumerate() {
                    if pred(v) {
                        w |= 1u64 << bit;
                    }
                }
                bits.values[word_idx] = w;
                word_idx += 1;
            }
        }};
    }

    // RTDB SQL semantics:
    // - `=` / `!=`: IEEE equality (`NaN = NaN` is false, `NaN != NaN` is true, `-0.0 = 0.0` is true).
    // - `<` / `<=` / `>` / `>=`: `TotalF64` total order (`-inf < finite < +inf < NaN`, `-0.0 == +0.0`, all NaNs equal).
    let rhs_total = TotalF64::new(lit);
    match op {
        BinaryOp::Eq => scan_chunks!(|v: f64| v == lit),
        BinaryOp::NotEq => scan_chunks!(|v: f64| v != lit),
        BinaryOp::Lt => scan_chunks!(|v: f64| TotalF64::new(v) < rhs_total),
        BinaryOp::LtEq => scan_chunks!(|v: f64| TotalF64::new(v) <= rhs_total),
        BinaryOp::Gt => scan_chunks!(|v: f64| TotalF64::new(v) > rhs_total),
        BinaryOp::GtEq => scan_chunks!(|v: f64| TotalF64::new(v) >= rhs_total),
        _ => return Ok(None),
    }

    apply_single_nulls(&mut bits, nulls);
    Ok(Some(bits))
}

fn eval_bool_scalar(
    op: BinaryOp,
    arr: &BooleanArray,
    lit: bool,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<TruthBits>> {
    let len = arr.len();
    let has_nulls = arr.null_count() > 0;
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };
    copy_boolean_buffer_to_words(arr.values(), &mut bits.values);
    match (op, lit) {
        (BinaryOp::Eq, true) | (BinaryOp::NotEq, false) | (BinaryOp::Gt, false) | (BinaryOp::GtEq, true) => {
            // result = v
        }
        (BinaryOp::Eq, false) | (BinaryOp::NotEq, true) | (BinaryOp::Lt, true) | (BinaryOp::LtEq, false) => {
            // result = !v
            for w in &mut bits.values {
                *w = !*w;
            }
        }
        (BinaryOp::Lt, false) | (BinaryOp::Gt, true) => {
            // always false (for non-null)
            bits.values.fill(0);
        }
        (BinaryOp::LtEq, true) | (BinaryOp::GtEq, false) => {
            // always true (for non-null)
            bits.values.fill(!0u64);
        }
        _ => return Ok(None),
    }
    apply_single_nulls(&mut bits, arr.nulls());
    Ok(Some(bits))
}

fn eval_utf8_scalar(
    op: BinaryOp,
    arr: &StringArray,
    lit: &str,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = arr.len();
    let has_nulls = arr.null_count() > 0;
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };
    let lit_bytes = lit.as_bytes();
    let nulls = arr.nulls();

    macro_rules! scan_str {
        ($pred:expr) => {{
            let pred = $pred;
            for row in 0..len {
                if row & 1023 == 0 {
                    execution.context.check_cancelled()?;
                }
                if nulls.is_none_or(|n| n.is_valid(row)) && pred(arr.value(row).as_bytes(), lit_bytes) {
                    set_bit(&mut bits.values, row);
                }
            }
        }};
    }

    match op {
        BinaryOp::Eq => scan_str!(|a: &[u8], b: &[u8]| a == b),
        BinaryOp::NotEq => scan_str!(|a: &[u8], b: &[u8]| a != b),
        BinaryOp::Lt => scan_str!(|a: &[u8], b: &[u8]| a < b),
        BinaryOp::LtEq => scan_str!(|a: &[u8], b: &[u8]| a <= b),
        BinaryOp::Gt => scan_str!(|a: &[u8], b: &[u8]| a > b),
        BinaryOp::GtEq => scan_str!(|a: &[u8], b: &[u8]| a >= b),
        _ => return Ok(None),
    }

    apply_single_nulls(&mut bits, nulls);
    Ok(Some(bits))
}

fn eval_binary_scalar(
    op: BinaryOp,
    arr: &BinaryArray,
    lit: &[u8],
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = arr.len();
    let has_nulls = arr.null_count() > 0;
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };
    let nulls = arr.nulls();

    macro_rules! scan_bin {
        ($pred:expr) => {{
            let pred = $pred;
            for row in 0..len {
                if row & 1023 == 0 {
                    execution.context.check_cancelled()?;
                }
                if nulls.is_none_or(|n| n.is_valid(row)) && pred(arr.value(row), lit) {
                    set_bit(&mut bits.values, row);
                }
            }
        }};
    }

    match op {
        BinaryOp::Eq => scan_bin!(|a: &[u8], b: &[u8]| a == b),
        BinaryOp::NotEq => scan_bin!(|a: &[u8], b: &[u8]| a != b),
        BinaryOp::Lt => scan_bin!(|a: &[u8], b: &[u8]| a < b),
        BinaryOp::LtEq => scan_bin!(|a: &[u8], b: &[u8]| a <= b),
        BinaryOp::Gt => scan_bin!(|a: &[u8], b: &[u8]| a > b),
        BinaryOp::GtEq => scan_bin!(|a: &[u8], b: &[u8]| a >= b),
        _ => return Ok(None),
    }

    apply_single_nulls(&mut bits, nulls);
    Ok(Some(bits))
}

fn eval_col_vs_col(
    op: BinaryOp,
    lcol: FlatCol<'_>,
    lkind: Option<FlatKind>,
    rcol: FlatCol<'_>,
    rkind: Option<FlatKind>,
    len: usize,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    if matches!(lcol, FlatCol::Null) || matches!(rcol, FlatCol::Null) {
        if let (Some(lk), Some(rk)) = (lkind, rkind)
            && lk != rk
        {
            return Ok(None);
        }
        return Ok(TruthBits::constant(len, None, memory));
    }
    let (Some(lk), Some(rk)) = (lkind, rkind) else {
        return Ok(None);
    };
    if lk != rk {
        return Ok(None);
    }

    match (lcol, rcol) {
        (FlatCol::Int64(l), FlatCol::Int64(r)) => {
            eval_i64_col_col(op, l.values(), l.nulls(), r.values(), r.nulls(), memory, execution)
        }
        (FlatCol::TimestampSecond(l), FlatCol::TimestampSecond(r)) => {
            eval_i64_col_col(op, l.values(), l.nulls(), r.values(), r.nulls(), memory, execution)
        }
        (FlatCol::TimestampMillisecond(l), FlatCol::TimestampMillisecond(r)) => {
            eval_i64_col_col(op, l.values(), l.nulls(), r.values(), r.nulls(), memory, execution)
        }
        (FlatCol::TimestampMicrosecond(l), FlatCol::TimestampMicrosecond(r)) => {
            eval_i64_col_col(op, l.values(), l.nulls(), r.values(), r.nulls(), memory, execution)
        }
        (FlatCol::TimestampNanosecond(l), FlatCol::TimestampNanosecond(r)) => {
            eval_i64_col_col(op, l.values(), l.nulls(), r.values(), r.nulls(), memory, execution)
        }
        (FlatCol::Float64(l), FlatCol::Float64(r)) => {
            eval_f64_col_col(op, l.values(), l.nulls(), r.values(), r.nulls(), memory, execution)
        }
        (FlatCol::Bool(l), FlatCol::Bool(r)) => {
            eval_bool_col_col(op, l, r, memory)
        }
        (FlatCol::Utf8(l), FlatCol::Utf8(r)) => {
            eval_utf8_col_col(op, l, r, memory, execution)
        }
        (FlatCol::Binary(l), FlatCol::Binary(r)) => {
            eval_binary_col_col(op, l, r, memory, execution)
        }
        _ => Ok(None),
    }
}

fn eval_i64_col_col(
    op: BinaryOp,
    lv: &[i64],
    ln: Option<&NullBuffer>,
    rv: &[i64],
    rn: Option<&NullBuffer>,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = lv.len();
    let has_nulls = ln.is_some_and(|n| n.null_count() > 0) || rn.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };

    macro_rules! scan_pair {
        ($pred:expr) => {{
            let pred = $pred;
            let mut word_idx = 0usize;
            for (lc, rc) in lv.chunks(64).zip(rv.chunks(64)) {
                if word_idx & 15 == 0 {
                    execution.context.check_cancelled()?;
                }
                let mut w = 0u64;
                for (bit, (&a, &b)) in lc.iter().zip(rc.iter()).enumerate() {
                    if pred(a, b) {
                        w |= 1u64 << bit;
                    }
                }
                bits.values[word_idx] = w;
                word_idx += 1;
            }
        }};
    }

    match op {
        BinaryOp::Eq => scan_pair!(|a: i64, b: i64| a == b),
        BinaryOp::NotEq => scan_pair!(|a: i64, b: i64| a != b),
        BinaryOp::Lt => scan_pair!(|a: i64, b: i64| a < b),
        BinaryOp::LtEq => scan_pair!(|a: i64, b: i64| a <= b),
        BinaryOp::Gt => scan_pair!(|a: i64, b: i64| a > b),
        BinaryOp::GtEq => scan_pair!(|a: i64, b: i64| a >= b),
        _ => return Ok(None),
    }

    apply_pair_nulls(&mut bits, ln, rn);
    Ok(Some(bits))
}

fn eval_f64_col_col(
    op: BinaryOp,
    lv: &[f64],
    ln: Option<&NullBuffer>,
    rv: &[f64],
    rn: Option<&NullBuffer>,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = lv.len();
    let has_nulls = ln.is_some_and(|n| n.null_count() > 0) || rn.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };

    macro_rules! scan_pair {
        ($pred:expr) => {{
            let pred = $pred;
            let mut word_idx = 0usize;
            for (lc, rc) in lv.chunks(64).zip(rv.chunks(64)) {
                if word_idx & 15 == 0 {
                    execution.context.check_cancelled()?;
                }
                let mut w = 0u64;
                for (bit, (&a, &b)) in lc.iter().zip(rc.iter()).enumerate() {
                    if pred(a, b) {
                        w |= 1u64 << bit;
                    }
                }
                bits.values[word_idx] = w;
                word_idx += 1;
            }
        }};
    }

    match op {
        BinaryOp::Eq => scan_pair!(|a: f64, b: f64| a == b),
        BinaryOp::NotEq => scan_pair!(|a: f64, b: f64| a != b),
        BinaryOp::Lt => scan_pair!(|a: f64, b: f64| TotalF64::new(a) < TotalF64::new(b)),
        BinaryOp::LtEq => scan_pair!(|a: f64, b: f64| TotalF64::new(a) <= TotalF64::new(b)),
        BinaryOp::Gt => scan_pair!(|a: f64, b: f64| TotalF64::new(a) > TotalF64::new(b)),
        BinaryOp::GtEq => scan_pair!(|a: f64, b: f64| TotalF64::new(a) >= TotalF64::new(b)),
        _ => return Ok(None),
    }

    apply_pair_nulls(&mut bits, ln, rn);
    Ok(Some(bits))
}

fn eval_bool_col_col(
    op: BinaryOp,
    l: &BooleanArray,
    r: &BooleanArray,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<TruthBits>> {
    let len = l.len();
    let has_nulls = l.null_count() > 0 || r.null_count() > 0;
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };
    let Some(mut rwords) = TruthBits::alloc(len, false, memory) else {
        return Ok(None);
    };
    copy_boolean_buffer_to_words(l.values(), &mut bits.values);
    copy_boolean_buffer_to_words(r.values(), &mut rwords.values);
    match op {
        BinaryOp::Eq => {
            for (a, &b) in bits.values.iter_mut().zip(rwords.values.iter()) {
                *a = !(*a ^ b);
            }
        }
        BinaryOp::NotEq => {
            for (a, &b) in bits.values.iter_mut().zip(rwords.values.iter()) {
                *a ^= b;
            }
        }
        BinaryOp::Lt => {
            for (a, &b) in bits.values.iter_mut().zip(rwords.values.iter()) {
                *a = (!*a) & b;
            }
        }
        BinaryOp::LtEq => {
            for (a, &b) in bits.values.iter_mut().zip(rwords.values.iter()) {
                *a = (!*a) | b;
            }
        }
        BinaryOp::Gt => {
            for (a, &b) in bits.values.iter_mut().zip(rwords.values.iter()) {
                *a &= !b;
            }
        }
        BinaryOp::GtEq => {
            for (a, &b) in bits.values.iter_mut().zip(rwords.values.iter()) {
                *a |= !b;
            }
        }
        _ => return Ok(None),
    }
    apply_pair_nulls(&mut bits, l.nulls(), r.nulls());
    Ok(Some(bits))
}

fn eval_utf8_col_col(
    op: BinaryOp,
    l: &StringArray,
    r: &StringArray,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = l.len();
    let has_nulls = l.null_count() > 0 || r.null_count() > 0;
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };
    let (ln, rn) = (l.nulls(), r.nulls());

    macro_rules! scan_pair {
        ($pred:expr) => {{
            let pred = $pred;
            for row in 0..len {
                if row & 1023 == 0 {
                    execution.context.check_cancelled()?;
                }
                if ln.is_none_or(|n| n.is_valid(row))
                    && rn.is_none_or(|n| n.is_valid(row))
                    && pred(l.value(row).as_bytes(), r.value(row).as_bytes())
                {
                    set_bit(&mut bits.values, row);
                }
            }
        }};
    }

    match op {
        BinaryOp::Eq => scan_pair!(|a: &[u8], b: &[u8]| a == b),
        BinaryOp::NotEq => scan_pair!(|a: &[u8], b: &[u8]| a != b),
        BinaryOp::Lt => scan_pair!(|a: &[u8], b: &[u8]| a < b),
        BinaryOp::LtEq => scan_pair!(|a: &[u8], b: &[u8]| a <= b),
        BinaryOp::Gt => scan_pair!(|a: &[u8], b: &[u8]| a > b),
        BinaryOp::GtEq => scan_pair!(|a: &[u8], b: &[u8]| a >= b),
        _ => return Ok(None),
    }

    apply_pair_nulls(&mut bits, ln, rn);
    Ok(Some(bits))
}

fn eval_binary_col_col(
    op: BinaryOp,
    l: &BinaryArray,
    r: &BinaryArray,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = l.len();
    let has_nulls = l.null_count() > 0 || r.null_count() > 0;
    let Some(mut bits) = TruthBits::alloc(len, has_nulls, memory) else {
        return Ok(None);
    };
    let (ln, rn) = (l.nulls(), r.nulls());

    macro_rules! scan_pair {
        ($pred:expr) => {{
            let pred = $pred;
            for row in 0..len {
                if row & 1023 == 0 {
                    execution.context.check_cancelled()?;
                }
                if ln.is_none_or(|n| n.is_valid(row))
                    && rn.is_none_or(|n| n.is_valid(row))
                    && pred(l.value(row), r.value(row))
                {
                    set_bit(&mut bits.values, row);
                }
            }
        }};
    }

    match op {
        BinaryOp::Eq => scan_pair!(|a: &[u8], b: &[u8]| a == b),
        BinaryOp::NotEq => scan_pair!(|a: &[u8], b: &[u8]| a != b),
        BinaryOp::Lt => scan_pair!(|a: &[u8], b: &[u8]| a < b),
        BinaryOp::LtEq => scan_pair!(|a: &[u8], b: &[u8]| a <= b),
        BinaryOp::Gt => scan_pair!(|a: &[u8], b: &[u8]| a > b),
        BinaryOp::GtEq => scan_pair!(|a: &[u8], b: &[u8]| a >= b),
        _ => return Ok(None),
    }

    apply_pair_nulls(&mut bits, ln, rn);
    Ok(Some(bits))
}

fn apply_single_nulls(bits: &mut TruthBits, nulls: Option<&NullBuffer>) {
    if let Some(valid) = &mut bits.valid {
        copy_nulls_to_words(nulls, bits.len, valid);
        for (v, &m) in bits.values.iter_mut().zip(valid.iter()) {
            *v &= m;
        }
    }
    mask_trailing_bits(&mut bits.values, bits.len);
}

fn apply_pair_nulls(bits: &mut TruthBits, ln: Option<&NullBuffer>, rn: Option<&NullBuffer>) {
    if let Some(valid) = &mut bits.valid {
        match (ln.filter(|n| n.null_count() > 0), rn.filter(|n| n.null_count() > 0)) {
            (Some(l), Some(r)) => {
                copy_boolean_buffer_to_words(l.inner(), valid);
                let chunks = r.inner().bit_chunks();
                let full = chunks.iter().len();
                for (dst, src) in valid.iter_mut().zip(chunks.iter()) {
                    *dst &= src;
                }
                if chunks.remainder_len() > 0 && full < valid.len() {
                    valid[full] &= chunks.remainder_bits();
                }
                mask_trailing_bits(valid, bits.len);
            }
            (Some(n), None) | (None, Some(n)) => {
                copy_boolean_buffer_to_words(n.inner(), valid);
            }
            (None, None) => {
                valid.fill(!0u64);
                mask_trailing_bits(valid, bits.len);
            }
        }
        for (v, &m) in bits.values.iter_mut().zip(valid.iter()) {
            *v &= m;
        }
    }
    mask_trailing_bits(&mut bits.values, bits.len);
}

fn eval_in_set(
    input: &ProgramNode,
    values: &[ProgramNode],
    negated: bool,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let memory = execution.context.memory();
    let len = batch.len;

    let ProgramNode::Lowered(LoweredNode::Column { index, data_type }) = input else {
        return Ok(None);
    };
    let Some((col, kind)) = bind_flat_col(batch, *index, data_type) else {
        return Ok(None);
    };

    if values.is_empty() {
        return Ok(TruthBits::constant(len, Some(negated), memory));
    }

    // Collect all candidate literals/parameters first. Any non-literal candidate falls back.
    let mut raw_vals = Vec::with_capacity(values.len());
    for candidate in values {
        let Some(v) = unwrap_literal_or_param(candidate, execution) else {
            return Ok(None);
        };
        raw_vals.push(v);
    }

    if let FlatCol::Null = col {
        // Verify candidate types are compatible plain scalars before returning all-NULL.
        for v in &raw_vals {
            if matches!(v, Value::Null | Value::Undefined) {
                continue;
            }
            if let Some(k) = kind {
                if FlatScalar::from_value(v, k).is_none() {
                    return Ok(None);
                }
            } else if !matches!(
                v,
                Value::I64(_)
                    | Value::F64(_)
                    | Value::Bool(_)
                    | Value::Utf8(_)
                    | Value::Binary(_)
                    | Value::Timestamp { timezone: Some(_), .. }
            ) {
                return Ok(None);
            }
        }
        return Ok(TruthBits::constant(len, None, memory));
    }

    let Some(kind) = kind else { return Ok(None); };
    let mut has_null = false;
    let mut scalars = Vec::with_capacity(raw_vals.len());
    for v in &raw_vals {
        let Some(s) = FlatScalar::from_value(v, kind) else {
            return Ok(None);
        };
        if matches!(s, FlatScalar::Null) {
            has_null = true;
        } else {
            scalars.push(s);
        }
    }

    let mut bits = match col {
        FlatCol::Int64(arr) => {
            let set: Vec<i64> = scalars
                .into_iter()
                .map(|s| match s {
                    FlatScalar::Int64(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            eval_in_i64(arr.values(), arr.nulls(), &set, has_null, memory, execution)?
        }
        FlatCol::TimestampSecond(arr) => {
            let set: Vec<i64> = scalars
                .into_iter()
                .map(|s| match s {
                    FlatScalar::Timestamp(v, _) => v,
                    _ => unreachable!(),
                })
                .collect();
            eval_in_i64(arr.values(), arr.nulls(), &set, has_null, memory, execution)?
        }
        FlatCol::TimestampMillisecond(arr) => {
            let set: Vec<i64> = scalars
                .into_iter()
                .map(|s| match s {
                    FlatScalar::Timestamp(v, _) => v,
                    _ => unreachable!(),
                })
                .collect();
            eval_in_i64(arr.values(), arr.nulls(), &set, has_null, memory, execution)?
        }
        FlatCol::TimestampMicrosecond(arr) => {
            let set: Vec<i64> = scalars
                .into_iter()
                .map(|s| match s {
                    FlatScalar::Timestamp(v, _) => v,
                    _ => unreachable!(),
                })
                .collect();
            eval_in_i64(arr.values(), arr.nulls(), &set, has_null, memory, execution)?
        }
        FlatCol::TimestampNanosecond(arr) => {
            let set: Vec<i64> = scalars
                .into_iter()
                .map(|s| match s {
                    FlatScalar::Timestamp(v, _) => v,
                    _ => unreachable!(),
                })
                .collect();
            eval_in_i64(arr.values(), arr.nulls(), &set, has_null, memory, execution)?
        }
        FlatCol::Float64(arr) => {
            // Canonicalize -0.0 -> +0.0 and exclude NaN (since NaN = x is always false in SQL).
            let set: Vec<u64> = scalars
                .into_iter()
                .filter_map(|s| match s {
                    FlatScalar::Float64(v) if !v.is_nan() => {
                        Some(if v == 0.0 { 0.0f64.to_bits() } else { v.to_bits() })
                    }
                    _ => None,
                })
                .collect();
            eval_in_f64(arr.values(), arr.nulls(), &set, has_null, memory, execution)?
        }
        FlatCol::Bool(arr) => {
            let mut has_true = false;
            let mut has_false = false;
            for s in scalars {
                match s {
                    FlatScalar::Bool(true) => has_true = true,
                    FlatScalar::Bool(false) => has_false = true,
                    _ => unreachable!(),
                }
            }
            eval_in_bool(arr, has_true, has_false, has_null, memory)?
        }
        FlatCol::Utf8(arr) => {
            let set: Vec<String> = scalars
                .into_iter()
                .map(|s| match s {
                    FlatScalar::Utf8(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            eval_in_utf8(arr, &set, has_null, memory, execution)?
        }
        FlatCol::Binary(arr) => {
            let set: Vec<Vec<u8>> = scalars
                .into_iter()
                .map(|s| match s {
                    FlatScalar::Binary(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            eval_in_binary(arr, &set, has_null, memory, execution)?
        }
        FlatCol::Null => unreachable!(),
    };

    if let Some(bits) = &mut bits && negated {
        bits.not_in_place();
    }
    Ok(bits)
}

fn finalize_in_nulls(bits: &mut TruthBits, input_nulls: Option<&NullBuffer>, has_null: bool) {
    // At entry, `bits.values` has bit i = 1 iff row i is valid and matched an element of the set.
    if let Some(valid) = &mut bits.valid {
        if has_null {
            // If `has_null` is true, non-matching rows become NULL; only matching rows are valid (TRUE).
            valid.copy_from_slice(&bits.values);
        } else {
            // Only input-NULL rows are NULL; matching rows are TRUE, non-matching valid rows are FALSE.
            copy_nulls_to_words(input_nulls, bits.len, valid);
            for (v, &m) in bits.values.iter_mut().zip(valid.iter()) {
                *v &= m;
            }
        }
        mask_trailing_bits(valid, bits.len);
    }
    mask_trailing_bits(&mut bits.values, bits.len);
}

fn eval_in_i64(
    values: &[i64],
    nulls: Option<&NullBuffer>,
    set: &[i64],
    has_null: bool,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = values.len();
    let needs_valid = has_null || nulls.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, needs_valid, memory) else {
        return Ok(None);
    };
    if set.is_empty() {
        finalize_in_nulls(&mut bits, nulls, has_null);
        return Ok(Some(bits));
    }
    if set.len() <= 8 {
        let mut word_idx = 0usize;
        for chunk in values.chunks(64) {
            if word_idx & 15 == 0 {
                execution.context.check_cancelled()?;
            }
            let base = word_idx * 64;
            let mut w = 0u64;
            for (bit, &v) in chunk.iter().enumerate() {
                if nulls.is_none_or(|n| n.is_valid(base + bit)) && set.contains(&v) {
                    w |= 1u64 << bit;
                }
            }
            bits.values[word_idx] = w;
            word_idx += 1;
        }
    } else {
        let Some(_set_charge) = memory.try_reserve(set.len().saturating_mul(size_of::<i64>() * 2)) else {
            return Ok(None);
        };
        let hash_set: HashSet<i64> = set.iter().copied().collect();
        let mut word_idx = 0usize;
        for chunk in values.chunks(64) {
            if word_idx & 15 == 0 {
                execution.context.check_cancelled()?;
            }
            let base = word_idx * 64;
            let mut w = 0u64;
            for (bit, &v) in chunk.iter().enumerate() {
                if nulls.is_none_or(|n| n.is_valid(base + bit)) && hash_set.contains(&v) {
                    w |= 1u64 << bit;
                }
            }
            bits.values[word_idx] = w;
            word_idx += 1;
        }
    }
    finalize_in_nulls(&mut bits, nulls, has_null);
    Ok(Some(bits))
}

fn eval_in_f64(
    values: &[f64],
    nulls: Option<&NullBuffer>,
    canonical_bits: &[u64],
    has_null: bool,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = values.len();
    let needs_valid = has_null || nulls.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, needs_valid, memory) else {
        return Ok(None);
    };
    if canonical_bits.is_empty() {
        finalize_in_nulls(&mut bits, nulls, has_null);
        return Ok(Some(bits));
    }
    let canon = |v: f64| -> Option<u64> {
        if v.is_nan() {
            None
        } else if v == 0.0 {
            Some(0.0f64.to_bits())
        } else {
            Some(v.to_bits())
        }
    };
    if canonical_bits.len() <= 8 {
        let mut word_idx = 0usize;
        for chunk in values.chunks(64) {
            if word_idx & 15 == 0 {
                execution.context.check_cancelled()?;
            }
            let base = word_idx * 64;
            let mut w = 0u64;
            for (bit, &v) in chunk.iter().enumerate() {
                if nulls.is_none_or(|n| n.is_valid(base + bit))
                    && let Some(cb) = canon(v)
                    && canonical_bits.contains(&cb)
                {
                    w |= 1u64 << bit;
                }
            }
            bits.values[word_idx] = w;
            word_idx += 1;
        }
    } else {
        let Some(_set_charge) =
            memory.try_reserve(canonical_bits.len().saturating_mul(size_of::<u64>() * 2))
        else {
            return Ok(None);
        };
        let hash_set: HashSet<u64> = canonical_bits.iter().copied().collect();
        let mut word_idx = 0usize;
        for chunk in values.chunks(64) {
            if word_idx & 15 == 0 {
                execution.context.check_cancelled()?;
            }
            let base = word_idx * 64;
            let mut w = 0u64;
            for (bit, &v) in chunk.iter().enumerate() {
                if nulls.is_none_or(|n| n.is_valid(base + bit))
                    && let Some(cb) = canon(v)
                    && hash_set.contains(&cb)
                {
                    w |= 1u64 << bit;
                }
            }
            bits.values[word_idx] = w;
            word_idx += 1;
        }
    }
    finalize_in_nulls(&mut bits, nulls, has_null);
    Ok(Some(bits))
}

fn eval_in_bool(
    arr: &BooleanArray,
    has_true: bool,
    has_false: bool,
    has_null: bool,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<TruthBits>> {
    let len = arr.len();
    let needs_valid = has_null || arr.null_count() > 0;
    let Some(mut bits) = TruthBits::alloc(len, needs_valid, memory) else {
        return Ok(None);
    };
    match (has_true, has_false) {
        (true, true) => {
            copy_nulls_to_words(arr.nulls(), len, &mut bits.values);
        }
        (true, false) => {
            copy_boolean_buffer_to_words(arr.values(), &mut bits.values);
            if let Some(nulls) = arr.nulls() {
                let chunks = nulls.inner().bit_chunks();
                let full = chunks.iter().len();
                for (dst, src) in bits.values.iter_mut().zip(chunks.iter()) {
                    *dst &= src;
                }
                if chunks.remainder_len() > 0 && full < bits.values.len() {
                    bits.values[full] &= chunks.remainder_bits();
                }
            }
        }
        (false, true) => {
            copy_boolean_buffer_to_words(arr.values(), &mut bits.values);
            for v in &mut bits.values {
                *v = !*v;
            }
            if let Some(nulls) = arr.nulls() {
                let chunks = nulls.inner().bit_chunks();
                let full = chunks.iter().len();
                for (dst, src) in bits.values.iter_mut().zip(chunks.iter()) {
                    *dst &= src;
                }
                if chunks.remainder_len() > 0 && full < bits.values.len() {
                    bits.values[full] &= chunks.remainder_bits();
                }
            }
            mask_trailing_bits(&mut bits.values, len);
        }
        (false, false) => {}
    }
    finalize_in_nulls(&mut bits, arr.nulls(), has_null);
    Ok(Some(bits))
}

fn eval_in_utf8(
    arr: &StringArray,
    set: &[String],
    has_null: bool,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = arr.len();
    let nulls = arr.nulls();
    let needs_valid = has_null || nulls.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, needs_valid, memory) else {
        return Ok(None);
    };
    if set.is_empty() {
        finalize_in_nulls(&mut bits, nulls, has_null);
        return Ok(Some(bits));
    }
    if set.len() <= 8 {
        for row in 0..len {
            if row & 1023 == 0 {
                execution.context.check_cancelled()?;
            }
            if nulls.is_none_or(|n| n.is_valid(row)) {
                let s = arr.value(row);
                if set.iter().any(|candidate| candidate.as_str() == s) {
                    set_bit(&mut bits.values, row);
                }
            }
        }
    } else {
        let Some(_set_charge) =
            memory.try_reserve(set.len().saturating_mul(size_of::<&str>() * 2))
        else {
            return Ok(None);
        };
        let hash_set: HashSet<&str> = set.iter().map(String::as_str).collect();
        for row in 0..len {
            if row & 1023 == 0 {
                execution.context.check_cancelled()?;
            }
            if nulls.is_none_or(|n| n.is_valid(row)) && hash_set.contains(arr.value(row)) {
                set_bit(&mut bits.values, row);
            }
        }
    }
    finalize_in_nulls(&mut bits, nulls, has_null);
    Ok(Some(bits))
}

fn eval_in_binary(
    arr: &BinaryArray,
    set: &[Vec<u8>],
    has_null: bool,
    memory: &Arc<MemoryBudget>,
    execution: &ExpressionExecution,
) -> Result<Option<TruthBits>> {
    let len = arr.len();
    let nulls = arr.nulls();
    let needs_valid = has_null || nulls.is_some_and(|n| n.null_count() > 0);
    let Some(mut bits) = TruthBits::alloc(len, needs_valid, memory) else {
        return Ok(None);
    };
    if set.is_empty() {
        finalize_in_nulls(&mut bits, nulls, has_null);
        return Ok(Some(bits));
    }
    if set.len() <= 8 {
        for row in 0..len {
            if row & 1023 == 0 {
                execution.context.check_cancelled()?;
            }
            if nulls.is_none_or(|n| n.is_valid(row)) {
                let b = arr.value(row);
                if set.iter().any(|candidate| candidate.as_slice() == b) {
                    set_bit(&mut bits.values, row);
                }
            }
        }
    } else {
        let Some(_set_charge) =
            memory.try_reserve(set.len().saturating_mul(size_of::<&[u8]>() * 2))
        else {
            return Ok(None);
        };
        let hash_set: HashSet<&[u8]> = set.iter().map(Vec::as_slice).collect();
        for row in 0..len {
            if row & 1023 == 0 {
                execution.context.check_cancelled()?;
            }
            if nulls.is_none_or(|n| n.is_valid(row)) && hash_set.contains(arr.value(row)) {
                set_bit(&mut bits.values, row);
            }
        }
    }
    finalize_in_nulls(&mut bits, nulls, has_null);
    Ok(Some(bits))
}
