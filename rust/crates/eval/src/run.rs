//! Single-owner synchronous `ProgramRun` driving both `Lowered` and `RowOnly` nodes over
//! `ColumnBatch` with lazy run-constant memoisation (Pass I §3.3, M12b, D1).
//!
//! - `Slot::{Pending, Ready(Value)}`: no `Failed` state — an error on first reach is raised
//!   immediately and never cached.
//! - Short-circuiting selection nodes pass active [`RowMask`]s so untaken branches (and any
//!   `RunConstSlot` inside them) are never evaluated.
//! - Batch evaluation carries Arrow columns through lowered expressions and materializes scalar operands on demand.

use std::{cmp::Ordering, sync::Arc};

use arrow_array::BooleanArray;
use arrow_buffer::BooleanBufferBuilder;
use rtdb_budget::{allocation::AllocationScope, memory::MemoryReservation};
use rtdb_columnar::{ArrowCell, ChargedColumn};
use rtdb_lang::{ComputeDispatch, ComputeHandle, EvalContext, FunctionCatalog, Selected};
use rtdb_lang::kernel::{ArgumentOrder, LiteralNull, OperandAccess};
use rtdb_plan::{BinaryOp, SubscriptBase, UnaryOp};
use rtdb_columnar::{Column, ColumnBatch, PredicateSelection};
use rtdb_value::{
    error::{Anomaly, Result},
    list_value::ListValue,
    logical::{LogicalType, ScalarType},
    numeric::integer,
    order::{OrderKey, compare_predicate_values},
    ordered::StructFields,
    value::Value,
};

use crate::parameters::{ArrowBinding, OverlayValue, ParameterValues};
use crate::program::{LikePattern, LoweredNode, Program, ProgramNode, RowOnlyNode, RunConstSlot};
use crate::regex_cache::compile_like_pattern;
use crate::selection::{RowMask, SelectionNode};

mod arrays;
mod column;

/// Borrowed row input for single-row evaluation (joins, mark probes, control statements).
pub trait RowInput: Sync {
    fn value(&self, index: usize, scope: Option<&AllocationScope>) -> Result<Option<Value>>;

    fn arrow_cell(&self, _index: usize) -> Option<ArrowCell<'_>> {
        None
    }

    fn arrow_backing(&self, _index: usize) -> Option<&Arc<MemoryReservation>> {
        None
    }
}

/// One row presented to [`ProgramRun::eval_row`].
#[derive(Clone, Copy)]
pub enum ExpressionRow<'a> {
    Values(&'a [Value]),
    Borrowed(&'a dyn RowInput),
}

#[derive(Clone, Copy)]
enum EvalInput<'b> {
    Batch(&'b ColumnBatch),
    Row(ExpressionRow<'b>),
}

impl EvalInput<'_> {
    fn read_cell(self, col_idx: usize, row: usize, ctx: &EvalContext<'_>) -> Result<Value> {
        match self {
            Self::Batch(batch) => {
                let col = batch.columns.get(col_idx).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::COLUMN_INDEX, "Column index out of batch bounds")
                })?;
                read_column_row(col, row)
            }
            Self::Row(ExpressionRow::Values(values)) => {
                values.get(col_idx).cloned().ok_or_else(|| {
                    Anomaly::from_code(crate::errors::COLUMN_INDEX, "Column index out of row bounds")
                })
            }
            Self::Row(ExpressionRow::Borrowed(input)) => input
                .value(col_idx, Some(ctx.allocation))?
                .ok_or_else(|| {
                    Anomaly::from_code(crate::errors::COLUMN_INDEX, "Column index out of row bounds")
                }),
        }
    }
}

/// Lazy run-constant slot state (Pass I M12b: no `Failed` variant; errors are uncached).
#[derive(Clone, Debug)]
enum Slot {
    Pending,
    Ready(Value),
}

/// Single-owner transient run of one [`Program`] over any number of [`ColumnBatch`]es.
pub struct ProgramRun<'a> {
    program: &'a Program,
    catalog: &'a FunctionCatalog,
    parameters: &'a dyn ParameterValues,
    slots: Vec<Slot>,
}

impl<'a> ProgramRun<'a> {
    pub fn new(
        program: &'a Program,
        catalog: &'a FunctionCatalog,
        parameters: &'a dyn ParameterValues,
    ) -> Self {
        Self {
            program,
            catalog,
            parameters,
            slots: vec![Slot::Pending; program.run_const_count],
        }
    }

    pub fn with_builtins(program: &'a Program, parameters: &'a dyn ParameterValues) -> Self {
        Self::new(program, FunctionCatalog::shared_builtins(), parameters)
    }

    /// Evaluates the bound program over `batch`, returning a charged Arrow column.
    pub fn eval_batch(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<ChargedColumn> {
        let (charged, _) = self.evaluate_page(batch, ctx)?;
        Ok(charged)
    }

    /// Evaluates the bound program over `batch`, returning a columnar [`Column`] and its memory owner.
    pub fn eval_column(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        let (charged, ty) = self.evaluate_page(batch, ctx)?;
        let field = Arc::new(rtdb_columnar::to_field("value", &ty)?);
        let owner = match charged.charge() {
            Some(charge) => Arc::clone(charge),
            None => ctx.budget.reserve(0)?,
        };
        let column = Column::Arrow {
            array: charged.into_array(),
            field,
            logical: Some(ty),
        };
        Ok((column, owner))
    }

    /// Evaluates a boolean predicate program over `batch`, returning three-valued SQL truth per row.
    pub fn eval_truth(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Option<bool>>> {
        let _scratch = ctx.budget.reserve(PredicateSelection::bitmap_bound(batch.len))?;
        Ok(self.evaluate_truth_page(batch, ctx)?.iter().collect())
    }

    /// Evaluates a boolean predicate program over `batch`, returning a funded [`PredicateSelection`].
    pub fn eval_predicate_selection(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<PredicateSelection> {
        let reservation = ctx.budget.reserve(PredicateSelection::bitmap_bound(batch.len))?;
        let _scratch = ctx.budget.reserve(PredicateSelection::bitmap_bound(batch.len) * 2)?;
        let truths = self.evaluate_truth_page(batch, ctx)?;
        let mut mask = BooleanBufferBuilder::new(batch.len);
        let mut count = 0usize;
        for truth in truths.iter() {
            let keep = truth == Some(true);
            mask.append(keep);
            count += usize::from(keep);
        }
        PredicateSelection::settled(BooleanArray::new(mask.finish(), None), count, reservation)
    }

    /// Evaluates the bound program over `batch` and returns the row values directly.
    pub fn eval_values(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        ctx.check_cancelled()?;
        if batch.len == 0 {
            return Ok(Vec::new());
        }
        let mask = RowMask::All(batch.len);
        self.eval_node_masked(&self.program.root, EvalInput::Batch(batch), &mask, ctx)
    }

    /// Evaluates the bound program on a single [`ExpressionRow`] without allocating a batch.
    pub fn eval_row(&mut self, row: ExpressionRow<'_>, ctx: &EvalContext<'_>) -> Result<Value> {
        ctx.check_cancelled()?;
        let mask = RowMask::All(1);
        let mut values = self.eval_node_masked(&self.program.root, EvalInput::Row(row), &mask, ctx)?;
        Ok(values.pop().unwrap_or(Value::Null))
    }

    /// Captures a reached list without unpacking its Arrow cells.
    pub fn eval_capture(&mut self, row: ExpressionRow<'_>, ctx: &EvalContext<'_>) -> Result<OverlayValue> {
        ctx.check_cancelled()?;
        let input = EvalInput::Row(row);
        let mask = RowMask::All(1);
        let mut captured = self.eval_captured_node(&self.program.root, input, &mask, ctx)?;
        Ok(captured.pop().unwrap_or(OverlayValue::Scalar(Value::Null)))
    }

    fn eval_captured_node(
        &mut self, node: &ProgramNode, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<OverlayValue>> {
        match node {
            ProgramNode::Lowered(LoweredNode::Column { index, .. }) => {
                if let EvalInput::Row(ExpressionRow::Borrowed(row)) = input
                    && let (Some(cell), Some(owner)) = (row.arrow_cell(*index), row.arrow_backing(*index))
                    && let Some(binding) = ArrowBinding::from_list_cell(cell, owner, self.program.result_type(), ctx.budget)?
                {
                    return Ok(vec![OverlayValue::Arrow(binding)]);
                }
            }
            ProgramNode::Lowered(LoweredNode::Parameter { index, .. }) => {
                if let Some((cell, owner)) = self.parameters.parameter_arrow_cell(*index)
                    && let Some(binding) = ArrowBinding::from_list_cell(cell, owner, self.program.result_type(), ctx.budget)?
                {
                    return Ok(vec![OverlayValue::Arrow(binding)]);
                }
            }
            ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) => {
                // Capture evaluates one virtual row. Keep its Arrow backing without
                // materializing the scalar normally stored in a run-constant slot.
                return self.eval_captured_node(inner, input, mask, ctx);
            }
            ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Case { branches, otherwise, .. })) => {
                let branch = self.selected_case_branch(branches, otherwise, input, mask, ctx)?;
                return self.eval_captured_node(branch, input, mask, ctx);
            }
            _ => {}
        }
        Ok(self.eval_node_masked(node, input, mask, ctx)?.into_iter().map(OverlayValue::Scalar).collect())
    }

    /// Evaluates a column-free program on a single virtual row (used for constant folding and
    /// pruning keys with the same lazy run-constant slots).
    pub fn eval_scalar(&mut self, ctx: &EvalContext<'_>) -> Result<Value> {
        self.eval_row(ExpressionRow::Values(&[]), ctx)
    }

    fn eval_run_const(
        &mut self,
        slot: RunConstSlot,
        inner: &ProgramNode,
        input: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        if mask.is_empty() {
            return Ok(Vec::new());
        }
        if let Slot::Ready(value) = &self.slots[slot.0] {
            return Ok(vec![value.clone(); mask.len()]);
        }
        let single_mask = RowMask::One(mask.iter().next().expect("nonempty selection"));
        let mut evaluated = self.eval_node_masked(inner, input, &single_mask, ctx)?;
        let value = evaluated.pop().unwrap_or(Value::Null);
        self.slots[slot.0] = Slot::Ready(value.clone());
        Ok(vec![value; mask.len()])
    }

    fn eval_node_masked(
        &mut self,
        node: &ProgramNode,
        input: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        if mask.is_empty() {
            return Ok(Vec::new());
        }
        ctx.check_cancelled()?;
        if let EvalInput::Batch(batch) = input {
            return self.read_vector_values(node, batch, mask, ctx);
        }
        match node {
            ProgramNode::Lowered(lowered) => self.eval_lowered(lowered, input, mask, ctx),
            ProgramNode::RowOnly(row_only) => self.eval_row_only(row_only, input, mask, ctx),
        }
    }

    fn eval_row_only(
        &mut self,
        node: &RowOnlyNode,
        input: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        match node {
            RowOnlyNode::RunConst { slot, inner, .. } => {
                self.eval_run_const(*slot, inner, input, mask, ctx)
            }
            RowOnlyNode::Call { dispatch, args, result_type } => {
                self.eval_call(dispatch, args, result_type, input, mask, ctx)
            }
        }
    }

    /// Determine whether the bound operand has one nonnull scalar type without
    /// evaluating its payload or choosing a CASE branch.
    fn scalar_operand_type(&self, node: &ProgramNode) -> Option<ScalarType> {
        let ty = match node {
            ProgramNode::Lowered(LoweredNode::Parameter { index, data_type }) =>
                self.parameters.parameter_type(*index).unwrap_or_else(|| data_type.clone()),
            ProgramNode::Lowered(LoweredNode::RunConst { inner, .. })
            | ProgramNode::RowOnly(RowOnlyNode::RunConst { inner, .. }) => return self.scalar_operand_type(inner),
            ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Case { branches, otherwise, .. }
                | SelectionNode::SimpleCase { branches, otherwise, .. })) => {
                let ty = self.scalar_operand_type(otherwise)?;
                return branches.iter().all(|(_, value)| self.scalar_operand_type(value).as_ref() == Some(&ty)).then_some(ty);
            }
            _ => node.data_type().clone(),
        };
        match ty { LogicalType::Scalar(scalar) => Some(scalar), _ => None }
    }

    /// Evaluate an operand only on rows whose already evaluated selector demands it.
    fn binary_is_literal_null(&self, op: BinaryOp, left: &ProgramNode, right: &ProgramNode) -> bool {
        (matches!(op, BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo)
            && ((is_null_literal(left) && self.scalar_operand_type(right).is_some())
                || (is_null_literal(right) && self.scalar_operand_type(left).is_some())))
            || (column::is_comparison(op) || op == BinaryOp::Concat)
                && (is_null_literal(left) || (is_null_literal(right) && !selects_payload(left)))
            || crate::program::binary_op_to_scalar(op).is_some_and(rtdb_lang::ScalarId::is_bitwise)
                && (is_null_literal(left) || is_null_literal(right))
    }

    fn eval_selected(
        &mut self,
        node: &ProgramNode,
        batch: EvalInput<'_>,
        mask: &RowMask,
        selector: &[Value],
        demanded: impl Fn(&Value) -> bool,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let active: Vec<_> = mask.iter().enumerate().zip(selector)
            .filter_map(|(position, value)| demanded(value).then_some(position)).collect();
        let rows = RowMask::Indices(active.iter().map(|&(_, row)| row).collect());
        let mut output = vec![Value::Null; mask.len()];
        for ((position, _), value) in active.into_iter().zip(self.eval_node_masked(node, batch, &rows, ctx)?) {
            output[position] = value;
        }
        Ok(output)
    }

    fn eval_lowered(
        &mut self,
        node: &LoweredNode,
        batch: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        match node {
            LoweredNode::Literal { value, .. } => Ok(vec![value.clone(); mask.len()]),

            LoweredNode::Column { index, .. } => {
                let mut out = Vec::with_capacity(mask.len());
                for (i, row) in mask.iter().enumerate() {
                    if i & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    out.push(batch.read_cell(*index, row, ctx)?);
                }
                Ok(out)
            }

            LoweredNode::Parameter { index, .. } => {
                let value = self.parameters.parameter_value(*index)?;
                Ok(vec![value; mask.len()])
            }

            LoweredNode::Correlated { depth, id, .. } => {
                let value = self
                    .parameters
                    .correlated_value(*depth, *id)?
                    .ok_or_else(|| {
                        Anomaly::from_code(crate::errors::MISSING_CORRELATED_COLUMN, "Correlated row is unavailable")
                    })?;
                Ok(vec![value; mask.len()])
            }

            LoweredNode::RunConst { slot, inner, .. } => {
                self.eval_run_const(*slot, inner, batch, mask, ctx)
            }

            LoweredNode::Call { dispatch, args, result_type } => {
                self.eval_call(dispatch, args, result_type, batch, mask, ctx)
            }

            LoweredNode::TextScore { column, analyzer, args, .. } => {
                let documents = self.eval_node_masked(&args[0], batch, mask, ctx)?;
                let probes = self.eval_node_masked(&args[1], batch, mask, ctx)?;
                documents.iter().zip(&probes).map(|(document, probe)| {
                    let Value::Utf8(document) = document else { return Ok(Value::Null); };
                    let Value::Utf8(probe) = probe else {
                        return if matches!(probe, Value::Null | Value::Undefined) { Ok(Value::Null) } else {
                            Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "SEARCH_SCORE query must be a string"))
                        };
                    };
                    let scores = ctx.text_scores.ok_or_else(|| {
                        Anomaly::from_code(rtdb_lang::errors::REQUIRES_INDEX, "SEARCH_SCORE requires admitted text statistics")
                    })?;
                    Ok(Value::F64(scores.score(column.0, probe, analyzer, document)?))
                }).collect()
            }

            LoweredNode::Cast { input, plan } => {
                let vals = self.eval_node_masked(input, batch, mask, ctx)?;
                let mut out = Vec::with_capacity(vals.len());
                for (i, v) in vals.iter().enumerate() {
                    if i & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    out.push(plan.apply_value(v, ctx)?);
                }
                Ok(out)
            }

            LoweredNode::Unary { op, input, .. } => {
                let predicate = unary_static_predicate(*op, input);
                if let Some(value) = predicate { return Ok(vec![Value::Bool(value); mask.len()]); }
                let vals = self.eval_node_masked(input, batch, mask, ctx)?;
                let mut out = Vec::with_capacity(vals.len());
                for v in &vals {
                    out.push(eval_unary(*op, v, self.catalog, ctx)?);
                }
                Ok(out)
            }

            LoweredNode::Binary { op: BinaryOp::Concat, left, right, .. } => {
                if is_null_literal(left) || (is_null_literal(right) && !selects_payload(left)) {
                    return Ok(vec![Value::Null; mask.len()]);
                }
                let left = self.eval_node_masked(left, batch, mask, ctx)?;
                let rows = RowMask::Indices(mask.iter().zip(&left)
                    .filter_map(|(row, value)| (!is_null(value)).then_some(row)).collect());
                let right = self.eval_node_masked(right, batch, &rows, ctx)?;
                let mut right = right.iter();
                left.iter().map(|left| {
                    ctx.check_cancelled()?;
                    if is_null(left) { return Ok(Value::Null); }
                    let right = right.next().expect("Concatenation evaluates the right side for each non-null left operand");
                    if is_null(right) { return Ok(Value::Null); }
                    eval_binary(BinaryOp::Concat, left, right, self.catalog, ctx)
                }).collect()
            }

            LoweredNode::Binary { op, left, right, .. } => {
                if self.binary_is_literal_null(*op, left, right) {
                    return Ok(vec![Value::Null; mask.len()]);
                }
                let predicate = column::is_comparison(*op);
                let (lvals, rvals) = if predicate && selects_payload(right) && !selects_payload(left) {
                    let right = self.eval_node_masked(right, batch, mask, ctx)?;
                    let left = self.eval_selected(left, batch, mask, &right, |value| !is_null(value), ctx)?;
                    (left, right)
                } else {
                    (self.eval_node_masked(left, batch, mask, ctx)?, self.eval_node_masked(right, batch, mask, ctx)?)
                };
                let mut out = Vec::with_capacity(lvals.len());
                for (i, (l, r)) in lvals.iter().zip(rvals.iter()).enumerate() {
                    if i & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    out.push(eval_binary(*op, l, r, self.catalog, ctx)?);
                }
                Ok(out)
            }

            LoweredNode::Selection(sel) => self.eval_selection(sel, batch, mask, ctx),

            LoweredNode::Field { input, name, .. } => self.eval_field(input, name, batch, mask, ctx),

            LoweredNode::Subscript { input, index, base, .. } => {
                let offset = subscript_offset(*base);
                if subscript_is_null(input, index, offset) {
                    return Ok(vec![Value::Null; mask.len()]);
                }
                let containers = self.eval_node_masked(input, batch, mask, ctx)?;
                let indices = self.eval_node_masked(index, batch, mask, ctx)?;
                containers.iter().zip(&indices).map(|(container, index)| subscript_value(container, index, offset)).collect()
            }

            LoweredNode::List { items, .. } => {
                let mut evaluated = Vec::with_capacity(items.len());
                for item in items {
                    evaluated.push(self.eval_node_masked(item, batch, mask, ctx)?);
                }
                let n = mask.len();
                let mut out = Vec::with_capacity(n);
                for row_pos in 0..n {
                    let mut row_items = Vec::with_capacity(evaluated.len());
                    for col in &evaluated {
                        row_items.push(col[row_pos].clone());
                    }
                    out.push(Value::List(ListValue::from(row_items)));
                }
                Ok(out)
            }

            LoweredNode::Struct { fields, .. } => {
                let mut evaluated = Vec::with_capacity(fields.len());
                for (name, field_node) in fields {
                    evaluated.push((name.as_str(), self.eval_node_masked(field_node, batch, mask, ctx)?));
                }
                let n = mask.len();
                let mut out = Vec::with_capacity(n);
                for row_pos in 0..n {
                    let mut map = StructFields::with_capacity(evaluated.len());
                    for (name, col) in &evaluated {
                        map.insert((*name).to_owned(), col[row_pos].clone());
                    }
                    out.push(Value::Struct(map));
                }
                Ok(out)
            }

            LoweredNode::RowCopy { columns, .. } => {
                let mut out = Vec::with_capacity(mask.len());
                for (i, row) in mask.iter().enumerate() {
                    if i & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    let mut map = StructFields::with_capacity(columns.len());
                    for (col_idx, name, _) in columns {
                        map.insert(name.clone(), batch.read_cell(*col_idx, row, ctx)?);
                    }
                    out.push(Value::Struct(map));
                }
                Ok(out)
            }

            LoweredNode::Like { input, pattern, escape, case_insensitive, negated, .. } => {
                if matches!(pattern, LikePattern::Dynamic(pattern) if is_null_literal(pattern)) && !selects_payload(input) {
                    return Ok(vec![Value::Null; mask.len()]);
                }
                let inputs = self.eval_node_masked(input, batch, mask, ctx)?;
                let mut out = Vec::with_capacity(inputs.len());
                match pattern {
                    LikePattern::Compiled(re) => {
                        for v in &inputs {
                            match v {
                                Value::Null | Value::Undefined => out.push(Value::Null),
                                Value::Utf8(text) => {
                                    let matched = re.is_match(text);
                                    out.push(Value::Bool(if *negated { !matched } else { matched }));
                                }
                                _ => {
                                    return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "LIKE requires text operand"));
                                }
                            }
                        }
                    }
                    LikePattern::Dynamic(pat_node) => {
                        let selecting = selects_payload(pat_node);
                        let rows = RowMask::Indices(mask.iter().zip(&inputs)
                            .filter_map(|(row, value)| (selecting || !is_null(value)).then_some(row)).collect());
                        let patterns = self.eval_node_masked(pat_node, batch, &rows, ctx)?;
                        let mut patterns = patterns.iter();
                        for input in &inputs {
                            let pattern = (selecting || !is_null(input)).then(|| {
                                patterns.next().expect("LIKE evaluates a pattern for each selected row")
                            });
                            let matched = match (input, pattern) {
                                (_, None | Some(Value::Null | Value::Undefined))
                                | (Value::Null | Value::Undefined, _) => None,
                                (Value::Utf8(text), Some(Value::Utf8(pattern))) => {
                                    let regex = compile_like_pattern(pattern, *escape, *case_insensitive)?;
                                    Some(regex.is_match(text))
                                }
                                (Value::Binary(text), Some(Value::Binary(pattern))) if !case_insensitive => {
                                    Some(rtdb_lang::regex::binary_like(text, pattern, ctx.allocation)?)
                                }
                                _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH,
                                    "LIKE requires matching text or binary operands")),
                            };
                            out.push(matched.map_or(Value::Null, |matched| Value::Bool(matched != *negated)));
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    fn eval_regex_predicate(
        &mut self,
        args: &[ProgramNode],
        batch: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        use rtdb_lang::{errors, regex::RegexProgram};

        let [text, pattern, flag] = args else {
            return Err(Anomaly::from_code(errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires text, pattern and flags"));
        };
        let mut result = vec![Value::Null; mask.len()];
        if args.iter().any(is_null_literal) {
            return Ok(result);
        }

        let flags = match flag {
            ProgramNode::Lowered(LoweredNode::Literal { value: Value::Utf8(flags), .. }) => flags.as_str(),
            _ => "",
        };
        let selected_flags = selects_payload(flag).then(|| self.eval_node_masked(flag, batch, mask, ctx)).transpose()?;
        let rows: Vec<_> = mask.iter().enumerate()
            .filter(|&(position, _)| selected_flags.as_ref().is_none_or(|values| !is_null(&values[position])))
            .collect();
        let wanted = RowMask::Indices(rows.iter().map(|&(_, row)| row).collect());
        let patterns = self.eval_node_masked(pattern, batch, &wanted, ctx)?;
        let mut compiled = std::collections::HashMap::<&str, RegexProgram>::new();
        let mut matched = Vec::new();
        for ((position, row), pattern) in rows.into_iter().zip(&patterns) {
            let Value::Utf8(pattern) = pattern else {
                if is_null(pattern) { continue; }
                return Err(Anomaly::from_code(errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires a text pattern"));
            };
            if let std::collections::hash_map::Entry::Vacant(entry) = compiled.entry(pattern.as_str()) {
                entry.insert(RegexProgram::compile(pattern, flags, ctx.allocation)?);
            }
            matched.push((position, row, pattern.as_str()));
        }
        let wanted = RowMask::Indices(matched.iter().map(|&(_, row, _)| row).collect());
        for ((position, _, pattern), text) in matched.into_iter().zip(self.eval_node_masked(text, batch, &wanted, ctx)?) {
            result[position] = match text {
                Value::Utf8(text) => Value::Bool(compiled[pattern].is_match(&text)),
                Value::Null | Value::Undefined => Value::Null,
                _ => return Err(Anomaly::from_code(errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires text input")),
            };
        }
        Ok(result)
    }

    fn eval_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        if matches!(node.data_type(), LogicalType::Scalar(_)) && !selects_payload(node) {
            return Ok(vec![Value::Null; mask.len()]);
        }
        match unwrap_run_const(node) {
            ProgramNode::Lowered(LoweredNode::Call { dispatch, args, .. })
            | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, .. })
                if dispatch.evaluation_policy().access == OperandAccess::PatchFields
                    && args.iter().all(|arg| arg.data_type() != &LogicalType::Nothing
                        && arg.data_type().legs().iter().all(|ty| matches!(ty, LogicalType::Struct(_) | LogicalType::Null))) =>
            {
                let [base, updates] = args.as_slice() else { unreachable!("bound PATCH arity"); };
                let base = self.eval_patch_field(base, name, input, mask, ctx)?;
                let updates = self.eval_patch_field(updates, name, input, mask, ctx)?;
                return Ok(base.into_iter().zip(updates).map(|(old, new)| if is_null(&new) { old } else { new }).collect());
            }
            _ => {}
        }
        Ok(self.eval_node_masked(node, input, mask, ctx)?.into_iter().map(|record| match record {
            Value::Struct(fields) => fields.get(name).cloned().unwrap_or(Value::Null),
            _ => Value::Null,
        }).collect())
    }

    fn eval_patch_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        let ProgramNode::Lowered(LoweredNode::Struct { fields, .. }) = unwrap_run_const(node) else {
            return self.eval_field(node, name, input, mask, ctx);
        };
        let mut selected = None;
        for (field, value) in fields {
            if field == name {
                selected = Some(self.eval_node_masked(value, input, mask, ctx)?);
            } else if !matches!(unwrap_run_const(value), ProgramNode::Lowered(LoweredNode::List { .. })) {
                self.eval_node_masked(value, input, mask, ctx)?;
            }
        }
        Ok(selected.unwrap_or_else(|| vec![Value::Null; mask.len()]))
    }

    fn eval_call(
        &mut self,
        dispatch: &ComputeDispatch,
        args: &[ProgramNode],
        result_type: &LogicalType,
        batch: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let policy = dispatch.evaluation_policy();
        if let OperandAccess::Array(access) = policy.access
            && let Some(values) = self.eval_array_call(access, args, batch, mask, ctx)
        {
            return values;
        }
        if policy.access == OperandAccess::NullIf && let [left, right] = args {
            let mut values = self.eval_node_masked(left, batch, mask, ctx)?;
            let active: Vec<_> = mask.iter().enumerate().zip(&values)
                .filter_map(|((position, row), value)| (!is_null(value)).then_some((position, row))).collect();
            let rows = RowMask::Indices(active.iter().map(|&(_, row)| row).collect());
            let right = self.eval_node_masked(right, batch, &rows, ctx)?;
            for ((position, _), right) in active.into_iter().zip(right) {
                if sql_eq_true(&values[position], &right, ctx)? { values[position] = Value::Null; }
            }
            return Ok(values);
        }
        if policy.access == OperandAccess::RegexPatternFirst {
            return self.eval_regex_predicate(args, batch, mask, ctx);
        }
        if policy.access == OperandAccess::NumericType && matches!(args, [arg] if !requires_numeric_payload(arg)) {
            return Ok(vec![Value::Null; mask.len()]);
        }
        if policy.access == OperandAccess::NullEquality && let [left, right] = args {
            for (nil, other) in [(left, right), (right, left)] {
                if is_null_literal(nil) && *other.data_type() != LogicalType::Nothing && !other.data_type().nullable() && !selects_payload(other) {
                    return Ok(vec![Value::Bool(true); mask.len()]);
                }
            }
        }
        if let OperandAccess::NullOrdering { first } = policy.access
            && let [left, right] = args
            && (is_null_literal(left) || is_null_literal(right))
        {
            let (other, null_first_operand) = if is_null_literal(left) { (right, true) } else { (left, false) };
            let nonnull = if null_first_operand == first { -1 } else { 1 };
            if !selects_payload(other) && !other.data_type().nullable() && *other.data_type() != LogicalType::Nothing {
                return Ok(vec![Value::I32(nonnull); mask.len()]);
            }
            return Ok(self.eval_node_masked(other, batch, mask, ctx)?.into_iter()
                .map(|value| Value::I32(if is_null(&value) { 0 } else { nonnull })).collect());
        }
        let skipped = match policy.literal_null {
            LiteralNull::Kernel | LiteralNull::SelectAll => None,
            LiteralNull::SkipAll => args.iter().any(is_null_literal).then_some(0),
            LiteralNull::SelectBeforeFirst => args.iter().position(is_null_literal),
            LiteralNull::SelectBeforePrefix(prefix) => args.iter().take(prefix).position(is_null_literal),
        };
        if let Some(null) = skipped {
            for arg in args[..null].iter().filter(|arg| selects_payload(arg)) {
                self.eval_node_masked(arg, batch, mask, ctx)?;
            }
            return Ok(vec![Value::Null; mask.len()]);
        }
        if policy.access == OperandAccess::AlwaysNull
            || (policy.literal_null == LiteralNull::SelectAll && args.iter().any(is_null_literal))
        {
            for arg in args.iter().filter(|arg| selects_payload(arg)) {
                self.eval_node_masked(arg, batch, mask, ctx)?;
            }
            return Ok(vec![Value::Null; mask.len()]);
        }
        if policy.access == OperandAccess::ParameterEntityId
            && let [ProgramNode::Lowered(LoweredNode::Parameter { index, .. })] = args
            && let Some((cell, _)) = self.parameters.parameter_arrow_cell(*index)
            && let Ok(id) = rtdb_columnar::read_execution_entity_id_as(None, cell.field, cell.array, cell.row)
        {
            let Some(id) = id else { return Ok(vec![Value::Null; mask.len()]); };
            let mut integer = [0; 8];
            let (tag, payload) = id.handle_parts(&mut integer);
            let bytes = rtdb_budget::allocation::checked_add(payload.len(), 1)?;
            ctx.allocation.reserve(rtdb_budget::allocation::checked_mul(bytes, mask.len())?)?;
            let mut handle = Vec::with_capacity(bytes);
            handle.push(tag);
            handle.extend_from_slice(payload);
            return Ok(vec![Value::Binary(handle); mask.len()]);
        }
        let mut eval_args = Vec::with_capacity(args.len());
        if policy.order == ArgumentOrder::FiniteFirst && let [input, scale] = args {
            let input = self.eval_node_masked(input, batch, mask, ctx)?;
            let scale = self.eval_selected(scale, batch, mask, &input, |value| {
                rtdb_value::numeric::number(value).is_some_and(f64::is_finite)
            }, ctx)?;
            eval_args.extend([input, scale]);
        } else if policy.order == ArgumentOrder::PresentSecond && let [base, input] = args {
            let input = self.eval_node_masked(input, batch, mask, ctx)?;
            let base = self.eval_selected(base, batch, mask, &input, |value| !is_null(value), ctx)?;
            eval_args.extend([base, input]);
        } else if policy.order == ArgumentOrder::IntervalOriginSource && let [stride, source, origin @ ..] = args
        {
            let strides = self.eval_node_masked(stride, batch, mask, ctx)?;
            let origins = origin.first().map(|origin| self.eval_node_masked(origin, batch, mask, ctx)).transpose()?;
            let source_rows = mask.iter().enumerate().filter_map(|(position, row)| {
                let present = |value: &Value| !matches!(value, Value::Null | Value::Undefined);
                (present(&strides[position]) && origins.as_ref().is_none_or(|origins| present(&origins[position]))).then_some((position, row))
            }).collect::<Vec<_>>();
            let selected = RowMask::Indices(source_rows.iter().map(|&(_, row)| row).collect());
            let mut sources = vec![Value::Null; mask.len()];
            for ((position, _), source) in source_rows.into_iter().zip(self.eval_node_masked(source, batch, &selected, ctx)?) {
                sources[position] = source;
            }
            eval_args.extend([strides, sources]);
            eval_args.extend(origins);
        } else if policy.order == ArgumentOrder::DeferNonNullCast && let [left, right] = args {
            let deferred = |node: &ProgramNode| matches!(node, ProgramNode::Lowered(LoweredNode::Cast { input, .. }) if !input.data_type().nullable());
            let left_first = !deferred(left) || deferred(right);
            let (first, second) = if left_first { (left, right) } else { (right, left) };
            let first_values = self.eval_node_masked(first, batch, mask, ctx)?;
            let second_values = if deferred(second) {
                let mut selected = Vec::new();
                let mut positions = Vec::new();
                for ((position, row), value) in mask.iter().enumerate().zip(&first_values) {
                    if !matches!(value, Value::Null | Value::Undefined) {
                        selected.push(row);
                        positions.push(position);
                    }
                }
                let mut values = vec![Value::Null; mask.len()];
                let reached = self.eval_node_masked(second, batch, &RowMask::Indices(selected), ctx)?;
                for (position, value) in positions.into_iter().zip(reached) { values[position] = value; }
                values
            } else {
                self.eval_node_masked(second, batch, mask, ctx)?
            };
            eval_args.extend(if left_first { [first_values, second_values] } else { [second_values, first_values] });
        } else if policy.order == ArgumentOrder::UntilNull {
            let mut active: Vec<_> = mask.iter().enumerate().collect();
            for arg in args {
                let mut column = vec![Value::Null; mask.len()];
                if !active.is_empty() {
                    let selected = RowMask::Indices(active.iter().map(|&(_, row)| row).collect());
                    let mut reached = self.eval_node_masked(arg, batch, &selected, ctx)?.into_iter();
                    active.retain(|&(position, _)| {
                        let value = reached.next().expect("each selected argument row produces a value");
                        let present = !is_null(&value);
                        column[position] = value;
                        present
                    });
                }
                eval_args.push(column);
            }
        } else {
            for arg in args {
                eval_args.push(self.eval_node_masked(arg, batch, mask, ctx)?);
            }
        }
        let n = mask.len();
        let mut out = Vec::with_capacity(n);
        let mut row_args = Vec::with_capacity(args.len());

        match dispatch {
            ComputeDispatch::Single(handle) => {
                let ov = self.catalog.compute_overload(*handle)?;
                for row_pos in 0..n {
                    if row_pos & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    row_args.clear();
                    for col in &eval_args {
                        row_args.push(col[row_pos].clone());
                    }
                    out.push(ov.kernel.eval_row(&row_args, result_type, ctx)?);
                }
            }
            ComputeDispatch::PerLeg(legs) => {
                for row_pos in 0..n {
                    if row_pos & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    row_args.clear();
                    for col in &eval_args {
                        row_args.push(col[row_pos].clone());
                    }
                    let handle = select_leg_handle(legs, &row_args)?;
                    let ov = self.catalog.compute_overload(handle)?;
                    out.push(ov.kernel.eval_row(&row_args, result_type, ctx)?);
                }
            }
        }
        Ok(out)
    }

    fn selected_case_branch<'node>(
        &mut self,
        branches: &'node [(ProgramNode, ProgramNode)],
        otherwise: &'node ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<&'node ProgramNode> {
        for (condition, then) in branches {
            let decision = self.eval_node_masked(condition, input, row, ctx)?;
            if matches!(decision.as_slice(), [Value::Bool(true)]) { return Ok(then); }
        }
        Ok(otherwise)
    }

    fn eval_selection(
        &mut self,
        selection: &SelectionNode,
        input: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        debug_assert_eq!(mask.len(), 1);
        let mut value = |node: &ProgramNode| -> Result<Value> {
            let mut rows = self.eval_node_masked(node, input, mask, ctx)?;
            Ok(rows.pop().expect("one active row"))
        };
        let result = match selection {
            SelectionNode::Case { branches, otherwise, .. } => {
                let branch = self.selected_case_branch(branches, otherwise, input, mask, ctx)?;
                return self.eval_node_masked(branch, input, mask, ctx);
            }
            SelectionNode::SimpleCase { operand, branches, otherwise, .. } => {
                let operand = value(operand)?;
                let mut selected = otherwise.as_ref();
                if !is_null(&operand) {
                    for (candidate, payload) in branches {
                        if sql_eq_true(&operand, &value(candidate)?, ctx)? {
                            selected = payload;
                            break;
                        }
                    }
                }
                value(selected)?
            }
            SelectionNode::Coalesce { items, .. } => {
                let mut result = Value::Null;
                for item in items {
                    let evaluated = value(item)?;
                    if !is_null(&evaluated) {
                        result = evaluated;
                        break;
                    }
                }
                result
            }
            SelectionNode::And { left, right, .. } | SelectionNode::Or { left, right, .. } => {
                let and = matches!(selection, SelectionNode::And { .. });
                let message = if and { "AND requires boolean operands" } else { "OR requires boolean operands" };
                let boolean = |value: &Value| match value {
                    Value::Bool(value) => Ok(Some(*value)),
                    Value::Null | Value::Undefined => Ok(None),
                    _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, message)),
                };
                let lhs = value(left)?;
                if boolean(&lhs)? == Some(!and) {
                    lhs
                } else {
                    let rhs = value(right)?;
                    boolean(&rhs)?;
                    if and { sql_and(lhs, rhs) } else { sql_or(lhs, rhs) }
                }
            }
            SelectionNode::Between { operand, low, high, symmetric, .. } => {
                let operand = value(operand)?;
                let mut compare = |lower, upper| -> Result<Value> {
                    let lower = sql_cmp(&operand, &value(lower)?, |order| order != Ordering::Less, ctx)?;
                    if lower == Value::Bool(false) {
                        return Ok(lower);
                    }
                    let upper = sql_cmp(&operand, &value(upper)?, |order| order != Ordering::Greater, ctx)?;
                    Ok(sql_and(lower, upper))
                };
                if is_null(&operand) {
                    Value::Null
                } else {
                    let forward = compare(low, high)?;
                    if *symmetric && forward != Value::Bool(true) {
                        sql_or(forward, compare(high, low)?)
                    } else {
                        forward
                    }
                }
            }
            SelectionNode::In { input, values, negated, .. } => {
                let lhs = value(input)?;
                let mut result = Some(false);
                for candidate in values {
                    let rhs = value(candidate)?;
                    match membership_comparison(&lhs, &rhs, ctx)? {
                        Some(true) => {
                            result = Some(true);
                            break;
                        }
                        Some(false) => {}
                        None => result = None,
                    }
                }
                result.map_or(Value::Null, |value| Value::Bool(value != *negated))
            }
        };
        Ok(vec![result])
    }

}

fn unwrap_run_const(mut node: &ProgramNode) -> &ProgramNode {
    while let ProgramNode::Lowered(LoweredNode::RunConst { inner, .. })
    | ProgramNode::RowOnly(RowOnlyNode::RunConst { inner, .. }) = node
    {
        node = inner;
    }
    node
}

/// A selection decides which payload to demand even when the enclosing
/// access could determine a null result from static types or bounds.
fn selects_payload(node: &ProgramNode) -> bool {
    match node {
        ProgramNode::Lowered(LoweredNode::Selection(_)) => true,
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. })
        | ProgramNode::RowOnly(RowOnlyNode::RunConst { inner, .. }) => selects_payload(inner),
        _ => false,
    }
}

fn is_null_literal(node: &ProgramNode) -> bool {
    matches!(node, ProgramNode::Lowered(LoweredNode::Literal { value: Value::Null | Value::Undefined, .. }))
}

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn read_column_row(col: &Column, row: usize) -> Result<Value> {
    col.value(row)
}

fn normalize_output_type(declared: &LogicalType, values: &[Value]) -> LogicalType {
    if values.is_empty() {
        return if matches!(declared, LogicalType::Nothing) {
            LogicalType::Null
        } else {
            declared.clone()
        };
    }
    let observed = LogicalType::join_all(
        &values
            .iter()
            .map(Value::logical_type)
            .collect::<Vec<_>>(),
    );
    if matches!(declared, LogicalType::Nothing) {
        observed
    } else if observed == *declared {
        declared.clone()
    } else {
        declared.join(&observed)
    }
}

fn select_leg_handle(
    legs: &[(Vec<LogicalType>, ComputeHandle)],
    row_args: &[Value],
) -> Result<ComputeHandle> {
    let actual: Vec<LogicalType> = row_args.iter().map(Value::logical_type).collect();
    for (combo, handle) in legs {
        if combo.len() == actual.len()
            && combo
                .iter()
                .zip(actual.iter())
                .all(|(expected, got)| {
                    got == expected
                        || matches!(got, LogicalType::Null | LogicalType::Nothing)
                        || expected.legs().contains(got)
                })
        {
            return Ok(*handle);
        }
    }
    legs.first().map(|(_, h)| *h).ok_or_else(|| {
        Anomaly::from_code(crate::errors::EMPTY_PER_LEG, "Empty PerLeg compute dispatch")
    })
}

fn subscript_offset(base: SubscriptBase) -> i128 {
    match base {
        SubscriptBase::Zero => 0,
        SubscriptBase::One => 1,
    }
}

fn subscript_is_null(input: &ProgramNode, index: &ProgramNode, offset: i128) -> bool {
    let out_of_bounds = matches!(index, ProgramNode::Lowered(LoweredNode::Literal { value, .. })
        if integer(value).is_some_and(|index| usize::try_from(index - offset).is_err()));
    (out_of_bounds || matches!(input.data_type(), LogicalType::Scalar(_))) && !selects_payload(input)
}

fn subscript_index(index: &Value, offset: i128) -> Result<Option<usize>> {
    if is_null(index) {
        return Ok(None);
    }
    let index = integer(index).ok_or_else(|| {
        Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "Subscript index must be an integer")
    })?;
    Ok(usize::try_from(index - offset).ok())
}

fn subscript_value(container: &Value, index: &Value, offset: i128) -> Result<Value> {
    if is_null(container) {
        return Ok(Value::Null);
    }
    let Some(index) = subscript_index(index, offset)? else {
        return Ok(Value::Null);
    };
    Ok(match container {
        Value::List(list) | Value::FixedSizeList(list) => list.view().get(index)
            .map(|value| value.into_owned()).unwrap_or(Value::Null),
        Value::Set(items) => items.get(index).cloned().unwrap_or(Value::Null),
        _ => Value::Null,
    })
}

fn statically_present(node: &ProgramNode) -> bool {
    *node.data_type() != LogicalType::Nothing && !node.data_type().nullable() && !selects_payload(node)
}

fn requires_numeric_payload(node: &ProgramNode) -> bool {
    let ty = node.data_type();
    *ty == LogicalType::Nothing || selects_payload(node)
        || ty.legs().iter().any(|ty| matches!(ty, LogicalType::Scalar(scalar) if rtdb_lang::types::is_numeric_scalar(scalar)))
}

fn unary_static_predicate(op: UnaryOp, input: &ProgramNode) -> Option<bool> {
    let ty = input.data_type();
    match op {
        UnaryOp::IsNull | UnaryOp::IsUnknown if statically_present(input) => Some(false),
        UnaryOp::IsNotNull if statically_present(input) => Some(true),
        UnaryOp::IsTrue | UnaryOp::IsFalse if !ty.legs().contains(&LogicalType::Scalar(ScalarType::Bool))
            && *ty != LogicalType::Nothing && !selects_payload(input) => Some(false),
        _ => None,
    }
}

fn eval_unary(
    op: UnaryOp,
    val: &Value,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    match op {
        UnaryOp::IsNull => Ok(Value::Bool(is_null(val))),
        UnaryOp::IsNotNull => Ok(Value::Bool(!is_null(val))),
        UnaryOp::IsTrue => Ok(Value::Bool(matches!(val, Value::Bool(true)))),
        UnaryOp::IsFalse => Ok(Value::Bool(matches!(val, Value::Bool(false)))),
        UnaryOp::IsUnknown => Ok(Value::Bool(is_null(val))),
        UnaryOp::Not => match val {
            Value::Null | Value::Undefined => Ok(Value::Null),
            Value::Bool(b) => Ok(Value::Bool(!b)),
            _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "NOT requires a boolean operand")),
        },
        UnaryOp::Negate => {
            let Selected::Compute { dispatch: ComputeDispatch::Single(h), result_type } =
                catalog.select_scalar(rtdb_lang::ScalarId::Negate, &[val.logical_type()])?
            else {
                return Err(Anomaly::from_code(crate::errors::NEGATE, "Negate must be compute"));
            };
            catalog
                .compute_overload(h)?
                .kernel
                .eval_row(std::slice::from_ref(val), &result_type, ctx)
        }
        UnaryOp::BitNot => {
            let Selected::Compute { dispatch: ComputeDispatch::Single(h), result_type } =
                catalog.select_scalar(rtdb_lang::ScalarId::BitNot, &[val.logical_type()])?
            else {
                return Err(Anomaly::from_code(crate::errors::BITNOT, "BitNot must be compute"));
            };
            catalog
                .compute_overload(h)?
                .kernel
                .eval_row(std::slice::from_ref(val), &result_type, ctx)
        }
    }
}

fn eval_binary(
    op: BinaryOp,
    left: &Value,
    right: &Value,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    let Some(scalar) = crate::program::binary_op_to_scalar(op) else {
        return Err(Anomaly::from_code(crate::errors::BINARY_OP, "Logical binary op must lower to Selection"));
    };
    let arg_types = [left.logical_type(), right.logical_type()];
    let Selected::Compute { dispatch, result_type } = catalog.select_scalar(scalar, &arg_types)? else {
        return Err(Anomaly::from_code(crate::errors::BINARY_EFFECT, "Binary operator cannot be an effect"));
    };
    let handle = match dispatch {
        ComputeDispatch::Single(h) => h,
        ComputeDispatch::PerLeg(legs) => select_leg_handle(&legs, &[left.clone(), right.clone()])?,
    };
    let ov = catalog.compute_overload(handle)?;
    ov.kernel.eval_row(&[left.clone(), right.clone()], &result_type, ctx)
}

fn membership_comparison(a: &Value, b: &Value, ctx: &EvalContext<'_>) -> Result<Option<bool>> {
    if is_null(a) || is_null(b) {
        return Ok(None);
    }
    let left = OrderKey::from_value(a, ctx.timezone)?;
    let right = OrderKey::from_value(b, ctx.timezone)?;
    Ok(left.sql_eq(&right))
}

fn sql_eq_true(a: &Value, b: &Value, ctx: &EvalContext<'_>) -> Result<bool> {
    Ok(membership_comparison(a, b, ctx)? == Some(true))
}

fn sql_cmp(
    a: &Value,
    b: &Value,
    pred: impl FnOnce(Ordering) -> bool,
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    let ord = compare_predicate_values(a, b, ctx.timezone)?;
    Ok(Value::Bool(pred(ord)))
}

fn sql_and(a: Value, b: Value) -> Value {
    match (a, b) {
        (Value::Bool(false), _) | (_, Value::Bool(false)) => Value::Bool(false),
        (Value::Bool(true), Value::Bool(true)) => Value::Bool(true),
        _ => Value::Null,
    }
}

fn sql_or(a: Value, b: Value) -> Value {
    match (a, b) {
        (Value::Bool(true), _) | (_, Value::Bool(true)) => Value::Bool(true),
        (Value::Bool(false), Value::Bool(false)) => Value::Bool(false),
        _ => Value::Null,
    }
}
