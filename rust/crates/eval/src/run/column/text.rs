use std::borrow::Cow;

use arrow_array::{LargeStringArray, StringArray, types::Float64Type};
use rtdb_budget::credit::Credit;
use rtdb_columnar::{FundedColumnBuilder, FundedPrimitiveBuilder, FundedStringBuilder};
use rtdb_lang::like::LikePatterns;
use rtdb_plan::ColumnId;

use super::*;
use crate::program::dangling_escape;

enum TextInput<'a> {
    Column(&'a Column),
    Literal(&'a str),
}

impl<'a> TextInput<'a> {
    fn direct(node: &'a ProgramNode, batch: &'a ColumnBatch) -> Option<Self> {
        match node {
            ProgramNode::Lowered(LoweredNode::Column { index, data_type })
                if matches!(rtdb_columnar::plain_scalar(data_type), Some(ScalarType::Utf8)) => {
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
    let parts = |row| {
        let Some(left) = left.read(row)? else { return Some(None); };
        Some(right.read(row)?.map(|right| [left, right]))
    };
    let mut bytes = 0usize;
    for (index, row) in mask.iter().enumerate() {
        if index & 0x3ff == 0 { ctx.check_cancelled()?; }
        match parts(row) {
            Some(Some([left, right])) => {
                bytes = rtdb_budget::allocation::checked_add(bytes, left.len())?;
                bytes = rtdb_budget::allocation::checked_add(bytes, right.len())?;
            }
            Some(None) => {}
            None => return Ok(None),
        }
    }

    let credit = Credit::with_chunk(ctx.budget, 0);
    let mut output = FundedStringBuilder::with_capacity(&credit, mask.len(), bytes)?;
    for (index, row) in mask.iter().enumerate() {
        if index & 0x3ff == 0 { ctx.check_cancelled()?; }
        match parts(row) {
            Some(Some(parts)) => output.append_value_parts(parts)?,
            Some(None) => output.append_null()?,
            None => return Ok(None),
        }
    }
    let output = output.finish()?;
    let ty = LogicalType::Scalar(ScalarType::Utf8);
    let ty = if output.array().null_count() > 0 { ty.maybe() } else { ty };
    Vector::new(ChargedColumn::from_funded(output, ctx.budget)?, ty)
        .map(BatchValue::Array).map(Some)
}

/// Outer absence declines an unfamiliar physical layout. Inner absence is SQL NULL.
fn input_text(column: &Column, row: usize) -> Option<Option<&str>> {
    let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
        return Some(None);
    };
    if row >= array.len() || !field.metadata().is_empty() {
        return None;
    }
    if array.data_type() == &DataType::Null {
        return Some(None);
    }
    if !matches!(logical.and_then(rtdb_columnar::plain_scalar), Some(ScalarType::Utf8)) {
        return None;
    }
    let strings = array.as_any().downcast_ref::<StringArray>()?;
    Some(strings.is_valid(row).then(|| strings.value(row)))
}

impl BatchValue {
    pub(super) fn text(&self, row: usize) -> Result<Option<Cow<'_, str>>> {
        if let BatchValue::Array(vector) = self {
            let array = vector.column.array();
            if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
                return Ok(strings
                    .is_valid(row)
                    .then(|| Cow::Borrowed(strings.value(row))));
            }
            if let Some(strings) = array.as_any().downcast_ref::<LargeStringArray>() {
                return Ok(strings
                    .is_valid(row)
                    .then(|| Cow::Borrowed(strings.value(row))));
            }
        }
        if let BatchValue::Scalar(Value::Utf8(value)) = self {
            return Ok(Some(Cow::Borrowed(value)));
        }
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
            if row & 0x3ff == 0 {
                ctx.check_cancelled()?;
            }
            let document = match documents.text(row) {
                Ok(document) => document,
                Err(error) if error.code == rtdb_lang::errors::FUNCTION_TYPE_MISMATCH => None,
                Err(error) => return Err(error),
            };
            let Some(document) = document else {
                output.append_null()?;
                continue;
            };
            let probe = probes.text(row).map_err(|error| {
                if error.code == rtdb_lang::errors::FUNCTION_TYPE_MISMATCH {
                    text_mismatch("SEARCH_SCORE query must be a string")
                } else {
                    error
                }
            })?;
            let score = probe
                .map(|probe| {
                    let scores = ctx.text_scores.ok_or_else(|| {
                        Anomaly::from_code(
                            rtdb_lang::errors::REQUIRES_INDEX,
                            "SEARCH_SCORE requires admitted text statistics",
                        )
                    })?;
                    scores.score(column.0, &probe, analyzer, &document)
                })
                .transpose()?;
            output.append_option(score)?;
        }
        let output = output.finish()?;
        credit.flush_unused();
        let ty = LogicalType::Scalar(ScalarType::F64);
        let ty = if output.array().null_count() > 0 {
            ty.maybe()
        } else {
            ty
        };
        Vector::new(ChargedColumn::from_funded(output, ctx.budget)?, ty).map(BatchValue::Array)
    }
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
        if matches!(pattern, LikePattern::Dynamic(pattern) if is_null_literal(pattern))
            && !selects_payload(input)
        {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        let input = self.eval_vector(input, batch, mask, ctx)?;
        let len = mask.len();
        match pattern {
            LikePattern::Compiled(pattern) => evaluate_boolean_rows(len, ctx, |row| {
                let text = input
                    .text(row)
                    .map_err(|error| replace_type_mismatch(error, "LIKE requires text operand"))?;
                Ok(text.map(|text| pattern.is_match(&text) != negated))
            }),
            LikePattern::Dynamic(pattern) => {
                let _scratch = bitmap_scratch(len, ctx)?;
                let patterns = if selects_payload(pattern) {
                    self.eval_vector(pattern, batch, mask, ctx)?
                } else {
                    self.eval_demanded(pattern, batch, mask, &input.present(len), ctx)?
                };
                let present = &input.present(len) & &patterns.present(len);
                let text_only = input.monomorphic_scalar() == Some(ScalarType::Utf8)
                    && patterns.monomorphic_scalar() == Some(ScalarType::Utf8);
                let mut programs = LikePatterns::new(escape, case_insensitive, ctx.allocation);
                evaluate_boolean_rows(len, ctx, |row| {
                    if !present.value(row) {
                        return Ok(None);
                    }
                    if text_only {
                        let (Some(lhs), Some(rhs)) = (input.text(row)?, patterns.text(row)?) else {
                            return Ok(None);
                        };
                        return Ok(Some(
                            programs.compiled(&rhs)?.ok_or_else(dangling_escape)?.is_match(&lhs)
                                != negated,
                        ));
                    }
                    let matched = match (input.read(row)?, patterns.read(row)?) {
                        (Value::Utf8(text), Value::Utf8(pattern)) => {
                            programs.compiled(&pattern)?.ok_or_else(dangling_escape)?.is_match(&text)
                        }
                        (Value::Binary(text), Value::Binary(pattern)) if !case_insensitive => {
                            rtdb_lang::regex::bytes_like(&text, &pattern)
                        }
                        _ => {
                            return Err(text_mismatch(
                                "LIKE requires matching text or binary operands",
                            ));
                        }
                    };
                    Ok(Some(matched != negated))
                })
            }
        }
    }

    pub(super) fn eval_vector_regex(
        &mut self,
        args: &[ProgramNode],
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        use rtdb_lang::regex::RegexProgram;
        use std::collections::{BTreeMap, btree_map::Entry};

        let [text, pattern, flag] = args else {
            return Err(text_mismatch("LIKE_REGEX requires text, pattern and flags"));
        };
        if args.iter().any(is_null_literal) {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        let flags = match flag {
            ProgramNode::Lowered(LoweredNode::Literal {
                value: Value::Utf8(flags),
                ..
            }) => flags.as_str(),
            _ => "",
        };
        let len = mask.len();
        let wanted = if selects_payload(flag) {
            self.eval_vector(flag, batch, mask, ctx)?.present(len)
        } else {
            arrow_buffer::BooleanBuffer::new_set(len)
        };
        let active = filtered_mask(mask, &wanted, ctx)?;
        let patterns = self.eval_vector(pattern, batch, &active, ctx)?;
        let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
            active.len(),
            size_of::<Option<Arc<RegexProgram>>>() + size_of::<(Cow<'_, str>, Arc<RegexProgram>)>(),
        )?)?;
        let mut compiled = BTreeMap::<Cow<'_, str>, Arc<RegexProgram>>::new();
        let mut programs = Vec::with_capacity(active.len());
        for pos in 0..active.len() {
            if pos & 0x3ff == 0 {
                ctx.check_cancelled()?;
            }
            let pattern = patterns.text(pos).map_err(|error| {
                replace_type_mismatch(error, "LIKE_REGEX requires a text pattern")
            })?;
            let program = pattern
                .map(|pattern| match compiled.entry(pattern) {
                    Entry::Occupied(entry) => Ok(Arc::clone(entry.get())),
                    Entry::Vacant(entry) => {
                        let program =
                            RegexProgram::compile(entry.key(), flags, ctx.allocation)?;
                        Ok::<_, Anomaly>(Arc::clone(entry.insert(Arc::new(program))))
                    }
                })
                .transpose()?;
            programs.push(program);
        }
        let demand = selection::lift_bits(&wanted, &programs.iter().map(Option::is_some).collect())?;
        let active = filtered_mask(mask, &demand, ctx)?;
        let text = self.eval_vector(text, batch, &active, ctx)?;
        let mut programs = programs.into_iter().flatten().enumerate();
        evaluate_boolean_rows(len, ctx, |row| {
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

fn replace_type_mismatch(error: Anomaly, message: &'static str) -> Anomaly {
    if error.code == rtdb_lang::errors::FUNCTION_TYPE_MISMATCH {
        text_mismatch(message)
    } else {
        error
    }
}
