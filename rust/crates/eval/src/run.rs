//! Single-owner synchronous `ProgramRun` driving both `Lowered` and `RowOnly` nodes over
//! `ColumnBatch` with lazy run-constant memoisation (Pass I §3.3, M12b, D1).
//!
//! - `Slot::{Pending, Ready(Value)}`: no `Failed` state — an error on first reach is raised
//!   immediately and never cached.
//! - Short-circuiting selection nodes pass active [`RowMask`]s so untaken branches (and any
//!   `RunConstSlot` inside them) are never evaluated.
//! - Batch evaluation carries Arrow columns through lowered expressions and materializes scalar operands on demand.

use std::{collections::BTreeMap, sync::Arc};

use arrow_buffer::BooleanBufferBuilder;
use rtdb_budget::{allocation::AllocationScope, memory::MemoryReservation};
use rtdb_columnar::ArrowCell;
#[cfg(test)]
use rtdb_columnar::ChargedColumn;
use rtdb_lang::{ComputeDispatch, ComputeHandle, EvalContext, FunctionCatalog, ScalarId, is_of_a_row, of_a_row};
use rtdb_lang::kernel::{ArgumentOrder, LiteralNull, OperandAccess};
use rtdb_plan::{BinaryOp, SubscriptBase, UnaryOp};
use rtdb_columnar::{Column, ColumnBatch, PredicateSelection};
use rtdb_lang::like::LikePatterns;
use rtdb_value::{
    error::{Anomaly, Result},
    list_value::ListValue,
    logical::{LogicalType, ScalarType},
    numeric::integer,
    order::{OrderKey, PredicateOrder},
    ordered::StructFields,
    truth::{self, Definite, Relation},
    value::Value,
};

use crate::parameters::{ArrowBinding, OverlayValue, ParameterValues};
use crate::program::{BoundKernel, BoundOperator, LikePattern, LoweredNode, Program, ProgramNode, RowOnlyNode, RunConstSlot, dangling_escape};
use crate::{row_mask::RowMask, selection::SelectionNode};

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
    /// The draws of the volatile expressions for the page or the row that is evaluated now.
    kept: Vec<column::Kept>,
    late_unary: BTreeMap<(ScalarId, [LogicalType; 1]), Result<BoundKernel>>,
    late_binary: BTreeMap<(ScalarId, [LogicalType; 2]), Result<BoundKernel>>,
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
            kept: (0..program.draw_count).map(|_| column::Kept::new()).collect(),
            late_unary: BTreeMap::new(),
            late_binary: BTreeMap::new(),
        }
    }

    pub fn with_builtins(program: &'a Program, parameters: &'a dyn ParameterValues) -> Self {
        Self::new(program, FunctionCatalog::shared_builtins(), parameters)
    }

    /// Evaluates the bound program over `batch`, returning a charged Arrow column.
    #[cfg(test)]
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
        self.open();
        let passes = self.passing(&self.program.root, batch, &RowMask::All(batch.len), ctx)?;
        let mut mask = BooleanBufferBuilder::new(batch.len);
        for passes in passes.iter() {
            mask.append(truth::tested(passes, Definite::IsTrue));
        }
        PredicateSelection::settled(mask.finish(), reservation)
    }

    /// Whether the predicate is true for one row, as a WHERE and an ON ask it: a conjunct that is false or unknown keeps the
    /// failure of another one from the row.
    pub fn row_passes(&mut self, row: ExpressionRow<'_>, ctx: &EvalContext<'_>) -> Result<bool> {
        self.open();
        self.passes(&self.program.root, EvalInput::Row(row), ctx)
    }

    fn passes(&mut self, node: &ProgramNode, input: EvalInput<'_>, ctx: &EvalContext<'_>) -> Result<bool> {
        ctx.check_cancelled()?;
        let Some((left, right)) = conjuncts(node) else {
            let mut value = self.eval_node_masked(node, input, &RowMask::All(1), ctx)?;
            return match value.pop().ok_or_else(row_missing)? {
                Value::Bool(passes) => Ok(passes),
                Value::Null | Value::Undefined => Ok(false),
                _ => Err(no_truth_value()),
            };
        };
        crate::nested(|| match self.passes(left, input, ctx) {
            Ok(true) => self.passes(right, input, ctx),
            Err(error) if is_of_a_row(&error) => match self.passes(right, input, ctx) {
                Ok(false) => Ok(false),
                Err(other) if !is_of_a_row(&other) => Err(other),
                _ => Err(error),
            },
            result => result,
        })
    }

    /// Evaluates the bound program over `batch` and returns the row values directly.
    #[cfg(test)]
    pub fn eval_values(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        ctx.check_cancelled()?;
        if batch.len == 0 {
            return Ok(Vec::new());
        }
        self.open();
        let mask = RowMask::All(batch.len);
        self.eval_node_masked(&self.program.root, EvalInput::Batch(batch), &mask, ctx)
    }

    /// Evaluates the bound program on a single [`ExpressionRow`] without allocating a batch.
    pub fn eval_row(&mut self, row: ExpressionRow<'_>, ctx: &EvalContext<'_>) -> Result<Value> {
        ctx.check_cancelled()?;
        self.open();
        let mask = RowMask::All(1);
        let mut values = self.eval_node_masked(&self.program.root, EvalInput::Row(row), &mask, ctx)?;
        values.pop().ok_or_else(row_missing)
    }

    /// Captures a reached list without unpacking its Arrow cells.
    pub fn eval_capture(&mut self, row: ExpressionRow<'_>, ctx: &EvalContext<'_>) -> Result<OverlayValue> {
        ctx.check_cancelled()?;
        self.open();
        let input = EvalInput::Row(row);
        let mask = RowMask::All(1);
        let mut captured = self.eval_captured_node(&self.program.root, input, &mask, ctx)?;
        captured.pop().ok_or_else(row_missing)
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

    #[allow(clippy::indexing_slicing, reason = "The program counts the slots it numbers, and the run opens that many.")]
    fn ready(&self, slot: RunConstSlot) -> Option<&Value> {
        match &self.slots[slot.0] {
            Slot::Ready(value) => Some(value),
            Slot::Pending => None,
        }
    }

    #[allow(clippy::indexing_slicing, reason = "The program counts the slots it numbers, and the run opens that many.")]
    fn settle(&mut self, slot: RunConstSlot, value: Value) {
        self.slots[slot.0] = Slot::Ready(value);
    }

    fn eval_run_const(
        &mut self,
        slot: RunConstSlot,
        inner: &ProgramNode,
        input: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let Some(first) = mask.iter().next() else {
            return Ok(Vec::new());
        };
        if let Some(value) = self.ready(slot) {
            return Ok(vec![value.clone(); mask.len()]);
        }
        let single_mask = RowMask::One(first);
        let mut evaluated = self.eval_node_masked(inner, input, &single_mask, ctx)?;
        let value = evaluated.pop().ok_or_else(row_missing)?;
        self.settle(slot, value.clone());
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
        crate::nested(|| match node {
            ProgramNode::Lowered(lowered) => self.eval_lowered(lowered, input, mask, ctx),
            ProgramNode::RowOnly(row_only) => self.eval_row_only(row_only, input, mask, ctx),
        })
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
            || (op.relation().is_some() || op == BinaryOp::Concat) && unknown_as_written(left, right)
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
        let values = self.eval_node_masked(node, batch, &rows, ctx)?;
        spread(mask.len(), active.into_iter().map(|(position, _)| position), values)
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

            LoweredNode::Drawn { slot, inner } => self.drawn_values(*slot, inner, batch, mask, ctx),

            LoweredNode::TextScore { column, analyzer, args, .. } => {
                let [document, probe] = args.as_slice() else {
                    return Err(text_score_arity());
                };
                let documents = self.eval_node_masked(document, batch, mask, ctx)?;
                let probes = self.eval_node_masked(probe, batch, mask, ctx)?;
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

            LoweredNode::Unary { op, kernel, input, .. } => {
                let predicate = unary_static_predicate(*op, input);
                if let Some(value) = predicate { return Ok(vec![Value::Bool(value); mask.len()]); }
                if *op == UnaryOp::IsTrue && conjuncts(input).is_some() { return Ok(vec![Value::Bool(self.passes(input, batch, ctx)?)]); }
                let vals = self.eval_node_masked(input, batch, mask, ctx)?;
                let mut out = Vec::with_capacity(vals.len());
                for v in &vals {
                    out.push(self.eval_unary(*op, kernel.as_ref(), v, ctx)?);
                }
                Ok(out)
            }

            LoweredNode::Binary { op: BinaryOp::Concat, kernel, left, right, .. } => {
                if unknown_as_written(left, right) {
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
                    let right = right.next().ok_or_else(row_missing)?;
                    if is_null(right) { return Ok(Value::Null); }
                    self.eval_binary(kernel, left, right, ctx)
                }).collect()
            }

            LoweredNode::Binary { op, kernel, left, right, .. } => {
                if self.binary_is_literal_null(*op, left, right) {
                    return Ok(vec![Value::Null; mask.len()]);
                }
                let predicate = op.relation().is_some();
                let (lvals, rvals) = if predicate && asks_right_first(left, right) {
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
                    out.push(self.eval_binary(kernel, l, r, ctx)?);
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
                        row_items.push(value_at(col, row_pos)?);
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
                        map.insert((*name).to_owned(), value_at(col, row_pos)?);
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
                        let mut programs = LikePatterns::new(*escape, *case_insensitive, ctx.allocation);
                        for input in &inputs {
                            let pattern = (selecting || !is_null(input)).then(|| {
                                patterns.next().ok_or_else(row_missing)
                            }).transpose()?;
                            let matched = match (input, pattern) {
                                (_, None | Some(Value::Null | Value::Undefined))
                                | (Value::Null | Value::Undefined, _) => None,
                                (Value::Utf8(text), Some(Value::Utf8(pattern))) => {
                                    Some(programs.compiled(pattern)?.ok_or_else(dangling_escape)?.is_match(text))
                                }
                                (Value::Binary(text), Some(Value::Binary(pattern))) if !case_insensitive => {
                                    Some(rtdb_lang::regex::bytes_like(text, pattern))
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
        let rows: Vec<_> = match &selected_flags {
            Some(flags) => mask.iter().enumerate().zip(flags)
                .filter_map(|(row, flag)| (!is_null(flag)).then_some(row)).collect(),
            None => mask.iter().enumerate().collect(),
        };
        let wanted = RowMask::Indices(rows.iter().map(|&(_, row)| row).collect());
        let patterns = self.eval_node_masked(pattern, batch, &wanted, ctx)?;
        let mut compiled = std::collections::BTreeMap::<&str, RegexProgram>::new();
        let mut matched = Vec::new();
        for ((position, row), pattern) in rows.into_iter().zip(&patterns) {
            let Value::Utf8(pattern) = pattern else {
                if is_null(pattern) { continue; }
                return Err(Anomaly::from_code(errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires a text pattern"));
            };
            if let std::collections::btree_map::Entry::Vacant(entry) = compiled.entry(pattern.as_str()) {
                entry.insert(RegexProgram::compile(pattern, flags, ctx.allocation)?);
            }
            matched.push((position, row, pattern.as_str()));
        }
        let wanted = RowMask::Indices(matched.iter().map(|&(_, row, _)| row).collect());
        for ((position, _, pattern), text) in matched.into_iter().zip(self.eval_node_masked(text, batch, &wanted, ctx)?) {
            *result.get_mut(position).ok_or_else(row_missing)? = match text {
                Value::Utf8(text) => {
                    let program = compiled.get(pattern).ok_or_else(row_missing)?;
                    Value::Bool(program.is_match(&text))
                }
                Value::Null | Value::Undefined => Value::Null,
                _ => return Err(Anomaly::from_code(errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires text input")),
            };
        }
        Ok(result)
    }

    fn eval_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        Ok(self.eval_named_field(node, name, input, mask, ctx)?.into_iter().map(|value| value.unwrap_or(Value::Null)).collect())
    }

    fn eval_named_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Option<Value>>> {
        if matches!(node.data_type(), LogicalType::Scalar(_)) && !selects_payload(node) {
            return Ok(vec![None; mask.len()]);
        }
        match unwrap_run_const(node) {
            ProgramNode::Lowered(LoweredNode::Call { dispatch, args, .. })
            | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, .. })
                if dispatch.evaluation_policy().access == OperandAccess::PatchFields
                    && args.iter().all(|arg| arg.data_type() != &LogicalType::Nothing
                        && arg.data_type().legs().iter().all(|ty| matches!(ty, LogicalType::Struct(_) | LogicalType::Null))) =>
            {
                let [base, updates] = args.as_slice() else {
                    return Err(Anomaly::from_code(rtdb_lang::errors::ARITY, "PATCH takes a record and its updates"));
                };
                let base = self.eval_patch_field(base, name, input, mask, ctx)?;
                let updates = self.eval_patch_field(updates, name, input, mask, ctx)?;
                return Ok(base.into_iter().zip(updates).map(|(old, new)| new.or(old)).collect());
            }
            _ => {}
        }
        Ok(self.eval_node_masked(node, input, mask, ctx)?.into_iter().map(|record| match record {
            Value::Struct(fields) => fields.get(name).cloned(),
            _ => None,
        }).collect())
    }

    /// The field of a record that a PATCH reads, or `None` where the record does not name it: a null that it names is one.
    fn eval_patch_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Option<Value>>> {
        let ProgramNode::Lowered(LoweredNode::Struct { fields, .. }) = unwrap_run_const(node) else {
            return self.eval_named_field(node, name, input, mask, ctx);
        };
        let mut selected = None;
        for (field, value) in fields {
            if field == name {
                selected = Some(self.eval_node_masked(value, input, mask, ctx)?.into_iter().map(Some).collect());
            } else if !matches!(unwrap_run_const(value), ProgramNode::Lowered(LoweredNode::List { .. })) {
                self.eval_node_masked(value, input, mask, ctx)?;
            }
        }
        Ok(selected.unwrap_or_else(|| vec![None; mask.len()]))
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
            let rows = RowMask::Indices(mask.iter().zip(&values)
                .filter_map(|(row, value)| (!is_null(value)).then_some(row)).collect());
            let right = self.eval_node_masked(right, batch, &rows, ctx)?;
            for (value, right) in values.iter_mut().filter(|value| !is_null(value)).zip(right) {
                if sql_eq_true(value, &right, ctx)? { *value = Value::Null; }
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
            for arg in args.iter().take(null).filter(|arg| selects_payload(arg)) {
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
            let mut source_rows = Vec::new();
            for ((position, row), stride) in mask.iter().enumerate().zip(&strides) {
                let origin = origins.as_ref().map(|origins| origins.get(position).ok_or_else(row_missing)).transpose()?;
                if !is_null(stride) && !origin.is_some_and(is_null) {
                    source_rows.push((position, row));
                }
            }
            let selected = RowMask::Indices(source_rows.iter().map(|&(_, row)| row).collect());
            let reached = self.eval_node_masked(source, batch, &selected, ctx)?;
            let sources = spread(mask.len(), source_rows.into_iter().map(|(position, _)| position), reached)?;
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
                let reached = self.eval_node_masked(second, batch, &RowMask::Indices(selected), ctx)?;
                spread(mask.len(), positions, reached)?
            } else {
                self.eval_node_masked(second, batch, mask, ctx)?
            };
            eval_args.extend(if left_first { [first_values, second_values] } else { [second_values, first_values] });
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
                        row_args.push(value_at(col, row_pos)?);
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
                        row_args.push(value_at(col, row_pos)?);
                    }
                    let handle = select_leg_handle(self.catalog, legs, &row_args)?;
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
            if let [decision] = decision.as_slice() && truth::tested(truth_of(decision), Definite::IsTrue) {
                return Ok(then);
            }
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
            rows.pop().ok_or_else(row_missing)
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
                let mut operand = |node: &ProgramNode| of_a_row(value(node).and_then(|value| boolean(&value)));
                let lhs = operand(left)?;
                truth_value(truth::joined(and, lhs, || operand(right))??)
            }
            SelectionNode::Between { operand, low, high, symmetric, order, .. } => {
                let mut subject = Subject::new(operand);
                let mut range = |low: &ProgramNode, high: &ProgramNode| -> Result<Result<Option<bool>>> {
                    let lower = subject.compared(low, &mut value, |a, b| ordered(*order, a, b, Relation::GtEq, ctx))?;
                    truth::joined(true, lower, || {
                        subject.compared(high, &mut value, |a, b| ordered(*order, a, b, Relation::LtEq, ctx))
                    })
                };
                let mut within = range(low, high)?;
                if *symmetric {
                    within = truth::joined(false, within, || range(high, low))?;
                }
                truth_value(within?)
            }
            SelectionNode::In { input, values, negated, .. } => {
                let mut subject = Subject::new(input);
                let mut listed: Result<Option<bool>> = Ok(Some(false));
                for candidate in values {
                    listed = truth::joined(false, listed, || {
                        subject.compared(candidate, &mut value, |a, b| membership_comparison(a, b, ctx))
                    })?;
                }
                let listed = listed?;
                truth_value(if *negated { truth::not(listed) } else { listed })
            }
        };
        Ok(vec![result])
    }

}

/// `len` values, null but for each of `values` at its place in `positions`.
fn spread(len: usize, positions: impl IntoIterator<Item = usize>, values: Vec<Value>) -> Result<Vec<Value>> {
    let mut output = vec![Value::Null; len];
    for (position, value) in positions.into_iter().zip(values) {
        *output.get_mut(position).ok_or_else(row_missing)? = value;
    }
    Ok(output)
}

fn value_at(column: &[Value], row: usize) -> Result<Value> {
    column.get(row).cloned().ok_or_else(row_missing)
}

/// The two sides of a conjunction that is asked only for true, itself or through IS TRUE.
fn conjuncts(node: &ProgramNode) -> Option<(&ProgramNode, &ProgramNode)> {
    match node {
        ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::And { left, right, .. })) => Some((left, right)),
        ProgramNode::Lowered(LoweredNode::Unary { op: UnaryOp::IsTrue, input, .. }) => conjuncts(input),
        ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) | ProgramNode::RowOnly(RowOnlyNode::RunConst { inner, .. }) => conjuncts(inner),
        _ => None,
    }
}

fn no_truth_value() -> Anomaly {
    Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "Predicate must evaluate to a boolean")
}

fn row_missing() -> Anomaly {
    Anomaly::from_code(crate::errors::COLUMN_INDEX, "An operand has no value for an active row")
}

fn text_score_arity() -> Anomaly {
    Anomaly::from_code(rtdb_lang::errors::ARITY, "SEARCH_SCORE takes a document and a query")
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

/// Whether a comparison is unknown without a look at its operands, because one of them is written as NULL.
fn unknown_as_written(left: &ProgramNode, right: &ProgramNode) -> bool {
    is_null_literal(left) || (is_null_literal(right) && !selects_payload(left))
}

/// Whether a comparison reads its right operand first, and the left one only beside a value.
fn asks_right_first(left: &ProgramNode, right: &ProgramNode) -> bool {
    selects_payload(right) && !selects_payload(left)
}

/// The operand of a BETWEEN or an IN. Each comparison of the written-out form reads it, and it is evaluated once for a row.
struct Subject<'a> { node: &'a ProgramNode, read: Option<Result<Value>> }

impl<'a> Subject<'a> {
    fn new(node: &'a ProgramNode) -> Self { Self { node, read: None } }

    /// What `subject <op> other` gives for the row, as if it were written out: it fails where a side that it reads fails.
    /// The outer error stops the query.
    fn compared(
        &mut self,
        other: &ProgramNode,
        value: &mut dyn FnMut(&ProgramNode) -> Result<Value>,
        compare: impl FnOnce(&Value, &Value) -> Result<Option<bool>>,
    ) -> Result<Result<Option<bool>>> {
        if unknown_as_written(self.node, other) {
            return Ok(Ok(None));
        }
        let first = if asks_right_first(self.node, other) {
            match of_a_row(value(other))? {
                Ok(other) if is_null(&other) => return Ok(Ok(None)),
                Ok(other) => Some(other),
                Err(error) => return Ok(Err(error)),
            }
        } else {
            None
        };
        if self.read.is_none() {
            self.read = Some(of_a_row(value(self.node))?);
        }
        let subject = match &self.read {
            Some(Ok(subject)) => subject,
            Some(Err(error)) => return Ok(Err(error.clone())),
            None => return Err(row_missing()),
        };
        let other = match first {
            Some(other) => other,
            None => match of_a_row(value(other))? {
                Ok(other) => other,
                Err(error) => return Ok(Err(error)),
            },
        };
        of_a_row(compare(subject, &other))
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

/// The overload for a row of a call whose argument has several types: the one that was planned for the types of its values,
/// and otherwise the first that takes them. A row whose values no overload takes is refused.
fn select_leg_handle(
    catalog: &FunctionCatalog,
    legs: &[(Vec<LogicalType>, ComputeHandle)],
    row_args: &[Value],
) -> Result<ComputeHandle> {
    let actual: Vec<LogicalType> = row_args.iter().map(Value::logical_type).collect();
    let planned = legs.iter().find(|(combo, _)| {
        combo.len() == actual.len()
            && combo.iter().zip(&actual).all(|(expected, got)| {
                matches!(got, LogicalType::Null | LogicalType::Nothing)
                    || expected.legs().contains(got)
                    // An integer can have another width than the planned one, and the legs of integers share one kernel.
                    || rtdb_lang::is_signed_integer(got) && expected.legs().iter().any(rtdb_lang::is_signed_integer)
            })
    });
    if let Some((_, handle)) = planned {
        return Ok(*handle);
    }
    // The type of a value can differ from its planned type: arithmetic widens a decimal, and a list has the type of its own
    // elements.
    let mut chosen: Option<ComputeHandle> = None;
    for (_, handle) in legs {
        if chosen.is_none_or(|chosen| handle.overload < chosen.overload)
            && catalog.compute_overload(*handle)?.params.matches(&actual)
        {
            chosen = Some(*handle);
        }
    }
    chosen.ok_or_else(|| {
        if legs.is_empty() { return Anomaly::from_code(crate::errors::EMPTY_PER_LEG, "Empty PerLeg compute dispatch"); }
        Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "No overload of the function takes the types of this row's arguments")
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

/// The index in a list of `len` elements that a subscript names, or `None` for one outside it.
fn subscript_index(index: &Value, offset: i128, len: usize) -> Result<Option<usize>> {
    if is_null(index) {
        return Ok(None);
    }
    let index = integer(index).ok_or_else(|| {
        Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "Subscript index must be an integer")
    })?;
    Ok(rtdb_lang::places::element_index(index, offset, len))
}

fn subscript_value(container: &Value, index: &Value, offset: i128) -> Result<Value> {
    if is_null(container) {
        return Ok(Value::Null);
    }
    let Some(index) = subscript_index(index, offset, container.list_view().map_or(0, |list| list.len()))? else {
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
        || ty.any_scalar_leg(rtdb_lang::types::is_numeric_scalar)
}

fn unary_static_predicate(op: UnaryOp, input: &ProgramNode) -> Option<bool> {
    let ty = input.data_type();
    match op {
        UnaryOp::IsNull | UnaryOp::IsUnknown if statically_present(input) => Some(false),
        UnaryOp::IsNotNull if statically_present(input) => Some(true),
        UnaryOp::IsTrue | UnaryOp::IsFalse if !ty.contains_scalar(&ScalarType::Bool)
            && *ty != LogicalType::Nothing && !selects_payload(input) => Some(false),
        _ => None,
    }
}

impl ProgramRun<'_> {
    fn eval_unary(
        &mut self,
        op: UnaryOp,
        bound: Option<&BoundOperator<1>>,
        val: &Value,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        match op {
            UnaryOp::IsNull | UnaryOp::IsUnknown => Ok(Value::Bool(truth::tested(presence(val), Definite::IsUnknown))),
            UnaryOp::IsNotNull => Ok(Value::Bool(truth::tested(presence(val), Definite::IsKnown))),
            UnaryOp::IsTrue => Ok(Value::Bool(truth::tested(truth_of(val), Definite::IsTrue))),
            UnaryOp::IsFalse => Ok(Value::Bool(truth::tested(truth_of(val), Definite::IsFalse))),
            UnaryOp::Not => match val {
                Value::Null | Value::Undefined | Value::Bool(_) => Ok(truth_value(truth::not(truth_of(val)))),
                _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "NOT requires a boolean operand")),
            },
            UnaryOp::Negate | UnaryOp::BitNot => eval_bound_operator(
                bound.ok_or_else(|| {
                    Anomaly::from_code(rtdb_lang::errors::UNKNOWN_OVERLOAD, "Unary operator has no bound kernel")
                })?,
                std::array::from_ref(val),
                &mut self.late_unary,
                self.catalog,
                ctx,
            ),
        }
    }

    fn eval_binary(
        &mut self,
        bound: &BoundOperator<2>,
        left: &Value,
        right: &Value,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        eval_bound_operator(bound, &[left.clone(), right.clone()], &mut self.late_binary, self.catalog, ctx)
    }
}

fn eval_bound_operator<const N: usize>(
    bound: &BoundOperator<N>,
    args: &[Value; N],
    late: &mut BTreeMap<(ScalarId, [LogicalType; N]), Result<BoundKernel>>,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    let types = args.each_ref().map(Value::logical_type);
    let resolved = match bound.row(&types) {
        Some(kernel) => kernel,
        // Deferred parameters and widened intermediate values can reveal a new type at execution.
        None => late.entry((bound.scalar, types)).or_insert_with_key(|(id, types)| {
            BoundOperator::resolve(*id, types, catalog)
        }),
    };
    let (kernel, result_type) = resolved.as_ref().map_err(Clone::clone)?;
    kernel.eval_row(args, result_type, ctx)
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
    Ok(truth::tested(membership_comparison(a, b, ctx)?, Definite::IsTrue))
}

/// An ordered comparison of two values: unknown when either is absent, else decided by their place in `order`.
fn ordered(order: PredicateOrder, a: &Value, b: &Value, relation: Relation, ctx: &EvalContext<'_>) -> Result<Option<bool>> {
    let order = if is_null(a) || is_null(b) {
        None
    } else {
        Some(order.compare(a, b, ctx.timezone)?.into())
    };
    Ok(truth::compared(relation, order))
}

/// A value's SQL truth. Every value other than a boolean is unknown.
fn truth_of(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(held) => Some(*held),
        _ => None,
    }
}

/// A value's presence as a truth, which `IS NULL` and `IS NOT NULL` test: known when present, unknown when absent.
fn presence(value: &Value) -> Option<bool> {
    (!is_null(value)).then_some(true)
}

fn truth_value(truth: Option<bool>) -> Value {
    truth.map_or(Value::Null, Value::Bool)
}

#[cfg(test)]
mod overload_tests {
    use super::*;
    use rtdb_lang::Selected;
    use rtdb_value::logical::ScalarType;

    /// (Unrun.)
    #[test]
    fn a_row_whose_type_was_not_planned_takes_the_overload_of_its_own_type() {
        let catalog = FunctionCatalog::shared_builtins();
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let bytes = LogicalType::Scalar(ScalarType::FixedSizeBinary(4));
        let argument = LogicalType::from_legs([text, bytes]);
        let Selected::Compute { dispatch: ComputeDispatch::PerLeg(legs), .. } =
            catalog.select_scalar(ScalarId::OctetLength, &[argument]).unwrap()
        else {
            panic!("a union has a leg for each type");
        };
        let overload = |value: Value| select_leg_handle(catalog, &legs, &[value]).map(|handle| handle.overload.0);
        assert_eq!(overload(Value::Utf8("ab".into())).unwrap(), 0);
        assert_eq!(overload(Value::FixedSizeBinary(vec![1; 4].into())).unwrap(), 1);
        assert_eq!(overload(Value::FixedSizeBinary(vec![1; 2].into())).unwrap(), 1);
        assert_eq!(overload(Value::Bool(true)).unwrap_err().code, rtdb_lang::errors::FUNCTION_TYPE_MISMATCH);
    }
}
