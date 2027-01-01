use std::borrow::Cow;

use arrow_array::{BinaryArray, LargeStringArray, StringArray, types::Float64Type};
use rtdb_budget::credit::Credit;
use rtdb_columnar::{FundedColumnBuilder, FundedPrimitiveBuilder, FundedStringBuilder};
use rtdb_lang::{like::LikePatterns, regex::RegexProgram};
use rtdb_plan::ColumnId;

use super::*;
use crate::program::dangling_escape;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_step;
use text_step::{CellText, ErrorAct, JoinedRow, LikeRow};

enum TextInput<'a> {
    Column(&'a Column),
    Literal(&'a str),
}

impl<'a> TextInput<'a> {
    fn direct(node: &'a ProgramNode, batch: &'a ColumnBatch) -> Option<Self> {
        match node {
            ProgramNode::Lowered(LoweredNode::Column { index, data_type })
                if rtdb_columnar::plain_scalar(data_type) == Some(&ScalarType::Utf8) => {
                    batch.columns.get(*index).map(Self::Column)
                }
            ProgramNode::Lowered(LoweredNode::Literal { value: Value::Utf8(text), .. }) => {
                Some(Self::Literal(text))
            }
            _ => None,
        }
    }

    fn read(&self, row: usize) -> Option<Option<&'a str>> {
        match self {
            Self::Column(column) => input_text(column, row),
            Self::Literal(text) => Some(Some(*text)),
        }
    }
}

/// Concatenates direct text operands without materializing selections or repeating literals.
pub(super) fn concat_text_inputs(
    left: &ProgramNode,
    right: &ProgramNode,
    batch: &ColumnBatch,
    mask: &RowMask,
    ctx: &EvalContext<'_>,
) -> Result<Option<BatchValue>> {
    let (Some(left), Some(right)) = (TextInput::direct(left, batch), TextInput::direct(right, batch)) else { return Ok(None); };
    let parts = |row| joined_text(left.read(row), right.read(row));
    let Some(bytes) = joined_bytes(&parts, mask, ctx)? else { return Ok(None); };
    build_joined(parts, bytes, mask, ctx)
}

fn poll_join(index: usize, ctx: &EvalContext<'_>) -> Result<()> {
    if column_step::read_vector_cancel_due(index) { ctx.check_cancelled()?; }
    Ok(())
}

fn build_joined<'t>(
    parts: impl Fn(usize) -> Option<Option<[&'t str; 2]>>, bytes: usize, mask: &RowMask, ctx: &EvalContext<'_>,
) -> Result<Option<BatchValue>> {
    let credit = Credit::with_chunk(ctx.budget, 0);
    let mut output = FundedStringBuilder::with_capacity(&credit, mask.len(), bytes)?;
    for (index, row) in mask.iter().enumerate() {
        poll_join(index, ctx)?;
        let Some(parts) = parts(row) else { return Ok(None); };
        match parts {
            Some(parts) => output.append_value_parts(parts)?,
            None => output.append_null()?,
        }
    }
    finish_joined(output.finish()?, ctx).map(Some)
}

fn finish_joined(output: FundedColumn, ctx: &EvalContext<'_>) -> Result<BatchValue> {
    let ty = scalar_type(ScalarType::Utf8, output.array().null_count());
    Vector::new(ChargedColumn::from_funded(output, ctx.budget)?, ty)
        .map(BatchValue::Array)
}

/// The type of a column of `scalar` with this many nulls.
fn scalar_type(scalar: ScalarType, nulls: usize) -> LogicalType {
    let ty = LogicalType::Scalar(scalar);
    if column_step::field_is_nullable(nulls) { ty.maybe() } else { ty }
}

/// The two texts that a row joins. The absences are those of [`input_text`].
fn joined_text<'t>(left: Option<Option<&'t str>>, right: Option<Option<&'t str>>) -> Option<Option<[&'t str; 2]>> {
    match text_step::joined_row(left.map(|text| text.is_some()), right.map(|text| text.is_some())) {
        JoinedRow::Decline => None,
        JoinedRow::Null => Some(None),
        JoinedRow::Join => Some(left.flatten().zip(right.flatten()).map(|(left, right)| [left, right])),
    }
}

/// The bytes of all joined texts, or none where a row declines.
fn joined_bytes<'t>(
    parts: impl Fn(usize) -> Option<Option<[&'t str; 2]>>, mask: &RowMask, ctx: &EvalContext<'_>,
) -> Result<Option<usize>> {
    let mut bytes = 0usize;
    for (index, row) in mask.iter().enumerate() {
        poll_join(index, ctx)?;
        let Some(parts) = parts(row) else { return Ok(None); };
        for part in parts.into_iter().flatten() {
            bytes = rtdb_budget::allocation::checked_add(bytes, part.len())?;
        }
    }
    Ok(Some(bytes))
}

/// Outer absence declines an unfamiliar physical layout. Inner absence is SQL NULL.
fn input_text(column: &Column, row: usize) -> Option<Option<&str>> {
    let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
        return Some(None);
    };
    let null_type = array.data_type() == &DataType::Null;
    let text_type = logical.and_then(rtdb_columnar::plain_scalar) == Some(&ScalarType::Utf8);
    match text_step::cell_text(row, array.len(), field.metadata().is_empty(), null_type, text_type) {
        CellText::Unfamiliar => None,
        CellText::Null => Some(None),
        CellText::Text => utf8_cell(array, row),
    }
}

fn utf8_cell(array: &dyn Array, row: usize) -> Option<Option<&str>> {
    let strings = array.as_any().downcast_ref::<StringArray>()?;
    Some(strings.is_valid(row).then(|| strings.value(row)))
}

/// The text of a row of an array of either offset width, or none where the array holds no plain text.
fn array_text(array: &ArrayRef, row: usize) -> Option<Option<&str>> {
    if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
        return Some(strings.is_valid(row).then(|| strings.value(row)));
    }
    let strings = array.as_any().downcast_ref::<LargeStringArray>()?;
    Some(strings.is_valid(row).then(|| strings.value(row)))
}

impl BatchValue {
    pub(super) fn text(&self, row: usize) -> Result<Option<Cow<'_, str>>> {
        if let BatchValue::Array(vector) = self
            && let Some(text) = array_text(vector.column.array(), row)
        {
            return Ok(text.map(Cow::Borrowed));
        }
        if let BatchValue::Scalar(Value::Utf8(value)) = self {
            return Ok(Some(Cow::Borrowed(value)));
        }
        self.owned_text(row)
    }

    fn owned_text(&self, row: usize) -> Result<Option<Cow<'_, str>>> {
        match self.read(row)? {
            Value::Utf8(value) => Ok(Some(Cow::Owned(value))),
            Value::Null | Value::Undefined => Ok(None),
            _ => Err(text_mismatch("Expected a text operand")),
        }
    }
}

impl ProgramRun<'_> {
    pub(super) fn eval_vector_text_score(
        &self,
        column: ColumnId,
        analyzer: &'static str,
        documents: BatchValue,
        probes: BatchValue,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let credit = Credit::new(ctx.budget);
        let mut output = FundedPrimitiveBuilder::<Float64Type>::with_capacity(&credit, len)?;
        for row in 0..len {
            if column_step::read_vector_cancel_due(row) {
                ctx.check_cancelled()?;
            }
            let Some(document) = optional_text(&documents, row)? else {
                output.append_null()?;
                continue;
            };
            let probe = probes.text(row)
                .map_err(|error| replace_type_mismatch(error, "SEARCH_SCORE query must be a string"))?;
            output.append_option(text_score(ctx, column, analyzer, probe.as_deref(), &document)?)?;
        }
        let output = output.finish()?;
        credit.flush_unused();
        let ty = scalar_type(ScalarType::F64, output.array().null_count());
        Vector::new(ChargedColumn::from_funded(output, ctx.budget)?, ty).map(BatchValue::Array)
    }
}

/// The text of a row, with an operand of another type taken for an absent one.
fn optional_text(value: &BatchValue, row: usize) -> Result<Option<Cow<'_, str>>> {
    value.text(row).or_else(|error| match text_step::error_act(is_mismatch(&error), true) {
        ErrorAct::Absent | ErrorAct::Reword => Ok(None),
        ErrorAct::Raise => Err(error),
    })
}

fn text_score(
    ctx: &EvalContext<'_>, column: ColumnId, analyzer: &str, probe: Option<&str>, document: &str,
) -> Result<Option<f64>> {
    if text_step::lacks_statistics(probe.is_some(), ctx.text_scores.is_some()) {
        return Err(Anomaly::from_code(
            rtdb_lang::errors::REQUIRES_INDEX,
            "SEARCH_SCORE requires admitted text statistics",
        ));
    }
    probe.zip(ctx.text_scores)
        .map(|(probe, scores)| scores.score(column.0, probe, analyzer, document))
        .transpose()
}

fn is_mismatch(error: &Anomaly) -> bool {
    error.code == rtdb_lang::errors::FUNCTION_TYPE_MISMATCH
}

fn text_mismatch(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, message)
}

impl ProgramRun<'_> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn eval_vector_like(
        &mut self,
        input: &ProgramNode,
        pattern: &LikePattern,
        escape: Option<char>,
        case_insensitive: bool,
        negated: bool,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let null_pattern = Self::null_pattern(pattern);
        if text_step::is_null_like(null_pattern, selects_payload(input)) {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        let input = self.eval_vector(input, batch, mask, ctx)?;
        let len = mask.len();
        match pattern {
            LikePattern::Compiled(pattern) => evaluate_boolean_rows(len, ctx, |row| {
                let text = input
                    .text(row)
                    .map_err(|error| replace_type_mismatch(error, "LIKE requires text operand"))?;
                Ok(text.map(|text| text_step::like_holds(pattern.is_match(&text), negated)))
            }),
            LikePattern::Dynamic(pattern) => {
                let _scratch = bitmap_scratch(len, ctx)?;
                let present = input.present(len);
                let patterns = self.like_patterns(pattern, &present, batch, mask, ctx)?;
                let programs = LikePatterns::new(escape, case_insensitive, ctx.allocation);
                like_rows(&input, &present, patterns, programs, case_insensitive, negated, ctx)
            }
        }
    }

    fn null_pattern(pattern: &LikePattern) -> bool {
        matches!(pattern, LikePattern::Dynamic(pattern) if is_null_literal(pattern))
    }

    /// A selection sees every row.
    /// An ordinary scalar is read once if any input is present.
    /// Other patterns keep the row order of the present inputs until the match.
    fn like_patterns(
        &mut self, pattern: &ProgramNode, present: &arrow_buffer::BooleanBuffer,
        batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<(BatchValue, usize)> {
        let scalar = matches!(pattern, ProgramNode::Lowered(
            LoweredNode::Literal { .. } | LoweredNode::Parameter { .. } | LoweredNode::Correlated { .. }
        ));
        if selects_payload(pattern) || (scalar && present.set_indices().next().is_some()) {
            return Ok((self.eval_vector(pattern, batch, mask, ctx)?, mask.len()));
        }
        let active = filtered_mask(mask, present, ctx)?;
        Ok((self.eval_vector(pattern, batch, &active, ctx)?, active.len()))
    }

    pub(super) fn eval_vector_regex(
        &mut self,
        args: &[ProgramNode],
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let [text, pattern, flag] = args else {
            return Err(text_mismatch("LIKE_REGEX requires text, pattern and flags"));
        };
        if text_step::null_regex(is_null_literal(text), is_null_literal(pattern), is_null_literal(flag)) {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        let len = mask.len();
        let wanted = if selects_payload(flag) {
            self.eval_vector(flag, batch, mask, ctx)?.present(len)
        } else {
            arrow_buffer::BooleanBuffer::new_set(len)
        };
        self.regex_active([text, pattern, flag], batch, mask, wanted, ctx)
    }

    fn regex_active(
        &mut self, [text, pattern, flag]: [&ProgramNode; 3], batch: &ColumnBatch, mask: &RowMask,
        wanted: arrow_buffer::BooleanBuffer, ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let active = filtered_mask(mask, &wanted, ctx)?;
        let patterns = self.eval_vector(pattern, batch, &active, ctx)?;
        let flags = regex_literal_flags(flag);
        if let BatchValue::Scalar(Value::Utf8(pattern)) = &patterns {
            ctx.check_cancelled()?;
            let program = RegexProgram::compile(pattern, flags, ctx.allocation)?;
            let text = self.eval_vector(text, batch, &active, ctx)?;
            return Self::match_regex(&text, std::iter::repeat_n(&program, active.len()), &wanted, ctx);
        }
        let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
            active.len(),
            size_of::<Option<Arc<RegexProgram>>>() + size_of::<(Cow<'_, str>, Arc<RegexProgram>)>(),
        )?)?;
        let programs = regex_programs(&patterns, active.len(), flags, ctx)?;
        let demand = selection::lift_bits(&wanted, &programs.iter().map(Option::is_some).collect())?;
        let active = filtered_mask(mask, &demand, ctx)?;
        let text = self.eval_vector(text, batch, &active, ctx)?;
        Self::match_regex(&text, programs.into_iter().flatten(), &demand, ctx)
    }

    fn match_regex<P: std::ops::Deref<Target = RegexProgram>>(
        text: &BatchValue, programs: impl Iterator<Item = P>, demand: &arrow_buffer::BooleanBuffer, ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let mut programs = programs.enumerate();
        evaluate_boolean_rows(demand.len(), ctx, |row| {
            if !demand.value(row) {
                return Ok(None);
            }
            let (position, program) = programs.next().ok_or_else(row_missing)?;
            let text = text
                .text(position)
                .map_err(|error| replace_type_mismatch(error, "LIKE_REGEX requires text input"))?;
            Ok(text.map(|text| program.is_match(&text)))
        })
    }
}

/// The byte storage of an ordinary SQL BINARY operand.
#[derive(Clone, Copy)]
enum LikeBytes<'a> {
    Scalar(&'a [u8]),
    Column(&'a BinaryArray),
}

impl<'a> LikeBytes<'a> {
    fn direct(value: &'a BatchValue) -> Option<Self> {
        match value {
            BatchValue::Scalar(Value::Binary(bytes)) => Some(Self::Scalar(bytes)),
            BatchValue::Array(vector)
                if rtdb_columnar::plain_scalar(&vector.logical) == Some(&ScalarType::Binary)
                    && vector.field.data_type() == &DataType::Binary && vector.field.metadata().is_empty() =>
            {
                vector.column.array().as_any().downcast_ref::<BinaryArray>().map(Self::Column)
            }
            _ => None,
        }
    }

    /// The caller has already checked both operands for null.
    fn present_bytes(self, row: usize) -> Option<&'a [u8]> {
        match self {
            Self::Scalar(bytes) => Some(bytes),
            Self::Column(array) => {
                let bytes = array.value_data();
                let span = rtdb_columnar::page::row_span(array.value_offsets(), row, bytes.len())?;
                bytes.get(span)
            }
        }
    }
}

/// LIKE over a column of patterns, each compiled where it differs from the one before.
fn like_rows(
    input: &BatchValue, present: &arrow_buffer::BooleanBuffer, (patterns, count): (BatchValue, usize),
    mut programs: LikePatterns<'_>, case_insensitive: bool, negated: bool, ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let text_only = text_step::both_text(
        input.monomorphic_scalar() == Some(ScalarType::Utf8), patterns.monomorphic_scalar() == Some(ScalarType::Utf8),
    );
    if text_only && let BatchValue::Scalar(Value::Utf8(pattern)) = &patterns {
        return like_broadcast(input, present, pattern, &mut programs, negated, ctx);
    }
    let pattern_present = patterns.present(count);
    let mut positions = 0..count;
    let binary = if case_insensitive || text_only {
        None
    } else {
        LikeBytes::direct(input).zip(LikeBytes::direct(&patterns))
    };
    evaluate_boolean_rows(present.len(), ctx, |row| {
        if !present.value(row) { return Ok(None); }
        let pos = if count == present.len() { row } else { positions.next().ok_or_else(row_missing)? };
        let matched = match text_step::like_row(pattern_present.value(pos), text_only) {
            LikeRow::Null => None,
            LikeRow::Text => match (input.text(row)?, patterns.text(pos)?) {
                (Some(text), Some(pattern)) => Some(like_text(&mut programs, &text, &pattern)?),
                _ => None,
            },
            LikeRow::Values => {
                let bytes = binary.and_then(|(left, right)| left.present_bytes(row).zip(right.present_bytes(pos)));
                Some(match bytes {
                    Some((text, pattern)) => rtdb_lang::regex::bytes_like(text, pattern),
                    None => {
                        let text = input.read_ref(row)?;
                        let pattern = patterns.read_ref(pos)?;
                        match_like(&text, Some(pattern.as_ref()), &mut programs, case_insensitive)?
                    }
                })
            }
        };
        Ok(matched.map(|matched| text_step::like_holds(matched, negated)))
    })
}

/// The first present text demands the program, including any escape error.
/// Later rows borrow it directly without comparing the pattern to the cache key.
fn like_broadcast(
    input: &BatchValue, present: &arrow_buffer::BooleanBuffer, pattern: &str, programs: &mut LikePatterns<'_>,
    negated: bool, ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let program = std::cell::LazyCell::new(move || {
        let cache = programs;
        cache.compiled(pattern)?.ok_or_else(dangling_escape)
    });
    evaluate_boolean_rows(present.len(), ctx, |row| {
        if !present.value(row) { return Ok(None); }
        let Some(text) = input.text(row)? else { return Ok(None); };
        match &*program {
            Ok(program) => Ok(Some(text_step::like_holds(program.is_match(&text), negated))),
            Err(error) => Err(error.clone()),
        }
    })
}

fn like_text(programs: &mut LikePatterns<'_>, text: &str, pattern: &str) -> Result<bool> {
    Ok(programs.compiled(pattern)?.ok_or_else(dangling_escape)?.is_match(text))
}

/// The program of each pattern. Equal patterns share one.
fn regex_programs(
    patterns: &BatchValue, len: usize, flags: &str, ctx: &EvalContext<'_>,
) -> Result<Vec<Option<Arc<RegexProgram>>>> {
    use std::collections::BTreeMap;

    let mut compiled = BTreeMap::<Cow<'_, str>, Arc<RegexProgram>>::new();
    let mut programs = Vec::with_capacity(len);
    for pos in 0..len {
        if column_step::read_vector_cancel_due(pos) {
            ctx.check_cancelled()?;
        }
        let pattern = patterns.text(pos)
            .map_err(|error| replace_type_mismatch(error, "LIKE_REGEX requires a text pattern"))?;
        let program = pattern.map(|pattern| cached_regex(&mut compiled, pattern, flags, ctx)).transpose()?;
        programs.push(program);
    }
    Ok(programs)
}

fn cached_regex<'a>(
    compiled: &mut std::collections::BTreeMap<Cow<'a, str>, Arc<RegexProgram>>,
    pattern: Cow<'a, str>, flags: &str, ctx: &EvalContext<'_>,
) -> Result<Arc<RegexProgram>> {
    use std::collections::btree_map::Entry;
    match compiled.entry(pattern) {
        Entry::Occupied(entry) => Ok(Arc::clone(entry.get())),
        Entry::Vacant(entry) => {
            let program = RegexProgram::compile(entry.key(), flags, ctx.allocation)?;
            Ok(Arc::clone(entry.insert(Arc::new(program))))
        }
    }
}

fn replace_type_mismatch(error: Anomaly, message: &'static str) -> Anomaly {
    match text_step::error_act(is_mismatch(&error), false) {
        ErrorAct::Reword | ErrorAct::Absent => text_mismatch(message),
        ErrorAct::Raise => error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_like_lends_the_selected_bytes_and_declines_annotated_storage() {
        let array = BinaryArray::from(vec![&b"skip"[..], &b"\xff\0"[..], &b"tail"[..]]).slice(1, 2);
        let first = array.value(0).as_ptr();
        let column = ChargedColumn::shared(Arc::new(array));
        let mut input = BatchValue::Array(Vector::new(column, LogicalType::Scalar(ScalarType::Binary)).unwrap());
        let bytes = LikeBytes::direct(&input).unwrap();
        assert_eq!(bytes.present_bytes(0).unwrap().as_ptr(), first);
        assert_eq!(bytes.present_bytes(1), Some(&b"tail"[..]));
        assert_eq!(bytes.present_bytes(2), None);
        let payload = vec![b'%', 0xff];
        let pointer = payload.as_ptr();
        let pattern = BatchValue::Scalar(Value::Binary(payload));
        let bytes = LikeBytes::direct(&pattern).unwrap();
        assert_eq!(bytes.present_bytes(413).unwrap().as_ptr(), pointer);
        if let BatchValue::Array(vector) = &mut input {
            Arc::make_mut(&mut vector.field).set_metadata([("opaque", "yes")]);
        }
        assert!(LikeBytes::direct(&input).is_none());
    }
}
