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
use rtdb_lang::{ComputeDispatch, EvalContext, FunctionCatalog, ScalarId, is_of_a_row, of_a_row};
use rtdb_lang::kernel::{ArgumentOrder, LiteralNull, OperandAccess};
use rtdb_plan::{BinaryOp, SubscriptBase, UnaryOp};
use rtdb_columnar::{Column, ColumnBatch, PredicateSelection};
use rtdb_lang::like::LikePatterns;
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_scalar::truth::{self, Definite, Relation},
    rtdb_storage_encoding::{
        list_value::ListValue,
        logical::{LogicalType, ScalarType},
        numeric::integer,
        order::{OrderKey, PredicateOrder},
        ordered::StructFields,
        value::Value,
    },
};

use crate::parameters::{ArrowBinding, OverlayValue, ParameterValues};
use crate::program::{BoundKernel, BoundOperator, LikePattern, LoweredNode, Program, ProgramNode, RowOnlyNode, RunConstSlot, SelectionNode, dangling_escape};
use crate::run_step::{
    self, ConjunctErrorResolution, ConjunctOutcome, ConjunctStep, OutputTypeChoice, UnaryPredKind,
};
use crate::row_mask::RowMask;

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
        PredicateSelection::from_arrow(passes, reservation)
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
            return self.passes_leaf(node, input, ctx);
        };
        crate::nested(|| {
            let left_res = self.passes(left, input, ctx);
            match run_step::conjunct_after_left(conjunct_outcome(&left_res)) {
                ConjunctStep::EvalRightDirect => self.passes(right, input, ctx),
                ConjunctStep::EvalRightAbsorbIfFalse => self.passes_after_row_error(left_res, right, input, ctx),
                ConjunctStep::ReturnFalse | ConjunctStep::PropagateLeftError => left_res,
            }
        })
    }

    fn passes_leaf(&mut self, node: &ProgramNode, input: EvalInput<'_>, ctx: &EvalContext<'_>) -> Result<bool> {
        let mut value = self.eval_node_masked(node, input, &RowMask::All(1), ctx)?;
        match value.pop().ok_or_else(row_missing)? {
            Value::Bool(passes) => Ok(passes),
            Value::Null | Value::Undefined => Ok(false),
            _ => Err(no_truth_value()),
        }
    }

    fn passes_after_row_error(
        &mut self, left_res: Result<bool>, right: &ProgramNode, input: EvalInput<'_>, ctx: &EvalContext<'_>,
    ) -> Result<bool> {
        let right_res = self.passes(right, input, ctx);
        match run_step::conjunct_resolve_row_error(conjunct_outcome(&right_res)) {
            ConjunctErrorResolution::ReturnFalse => Ok(false),
            ConjunctErrorResolution::PropagateRightError => right_res,
            ConjunctErrorResolution::PropagateLeftError => left_res,
        }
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
        if let Some(overlay) = self.try_capture_arrow_list(node, input, ctx)? {
            return Ok(vec![overlay]);
        }
        match node {
            ProgramNode::Lowered(LoweredNode::RunConst { inner, .. }) => self.eval_captured_node(inner, input, mask, ctx),
            ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Case { branches, otherwise, .. })) => {
                let branch = self.selected_case_branch(branches, otherwise, input, mask, ctx)?;
                self.eval_captured_node(branch, input, mask, ctx)
            }
            _ => Ok(self.eval_node_masked(node, input, mask, ctx)?.into_iter().map(OverlayValue::Scalar).collect()),
        }
    }

    fn try_capture_arrow_list(
        &self, node: &ProgramNode, input: EvalInput<'_>, ctx: &EvalContext<'_>,
    ) -> Result<Option<OverlayValue>> {
        let cell_owner = match (node, input) {
            (ProgramNode::Lowered(LoweredNode::Column { index, .. }), EvalInput::Row(ExpressionRow::Borrowed(row))) =>
                row.arrow_cell(*index).zip(row.arrow_backing(*index)),
            (ProgramNode::Lowered(LoweredNode::Parameter { index, .. }), _) => self.parameters.parameter_arrow_cell(*index),
            _ => None,
        };
        let Some((cell, owner)) = cell_owner else { return Ok(None); };
        Ok(ArrowBinding::from_list_cell(cell, owner, self.program.result_type(), ctx.budget)?.map(OverlayValue::Arrow))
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
        let node = unwrap_run_const(node);
        match node {
            ProgramNode::Lowered(LoweredNode::Parameter { index, data_type }) => {
                Self::scalar_type_of(self.parameters.parameter_type(*index).as_ref().unwrap_or(data_type))
            }
            ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Case { branches, otherwise, .. }
                | SelectionNode::SimpleCase { branches, otherwise, .. })) => {
                self.scalar_case_operand_type(branches, otherwise)
            }
            _ => Self::scalar_type_of(node.data_type()),
        }
    }

    fn scalar_type_of(ty: &LogicalType) -> Option<ScalarType> {
        match ty { LogicalType::Scalar(scalar) => Some(scalar.clone()), _ => None }
    }

    fn scalar_case_operand_type(&self, branches: &[(ProgramNode, ProgramNode)], otherwise: &ProgramNode) -> Option<ScalarType> {
        let ty = self.scalar_operand_type(otherwise)?;
        branches.iter().all(|(_, value)| self.scalar_operand_type(value).as_ref() == Some(&ty)).then_some(ty)
    }

    /// Only arithmetic beside a literal null needs the other operand's scalar type.
    fn binary_is_literal_null(&self, op: BinaryOp, left: &ProgramNode, right: &ProgramNode) -> bool {
        let left_null = is_null_literal(left);
        let right_null = is_null_literal(right);
        if !left_null && !right_null {
            return false;
        }
        let is_arith = matches!(op, BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo);
        let is_rel_or_concat = op.relation().is_some() || op == BinaryOp::Concat;
        let is_bitwise = crate::program::binary_op_to_scalar(op).is_some_and(rtdb_lang::ScalarId::is_bitwise);
        run_step::binary_literal_null_short_circuit(
            is_arith, is_rel_or_concat, is_bitwise,
            left_null, right_null,
            is_arith && right_null && self.scalar_operand_type(left).is_some(),
            is_arith && left_null && self.scalar_operand_type(right).is_some(),
            is_rel_or_concat && right_null && selects_payload(left),
        )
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
        let (positions, rows): (Vec<_>, Vec<_>) = active.into_iter().unzip();
        let values = self.eval_node_masked(node, batch, &RowMask::Indices(rows), ctx)?;
        spread(mask.len(), &positions, values)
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
            LoweredNode::Column { index, .. } => self.eval_column_node(*index, batch, mask, ctx),
            LoweredNode::Parameter { index, .. } => Ok(vec![self.parameters.parameter_value(*index)?; mask.len()]),
            _ => self.eval_lowered_reads(node, batch, mask, ctx),
        }
    }

    fn eval_lowered_reads(
        &mut self, node: &LoweredNode, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        match node {
            LoweredNode::Correlated { depth, id, .. } => self.eval_correlated_node(*depth, *id, mask),
            LoweredNode::RunConst { slot, inner, .. } => self.eval_run_const(*slot, inner, batch, mask, ctx),
            LoweredNode::Call { dispatch, args, result_type } => self.eval_call(dispatch, args, result_type, batch, mask, ctx),
            LoweredNode::Drawn { slot, inner } => self.drawn_values(*slot, inner, batch, mask, ctx),
            _ => self.eval_lowered_ops(node, batch, mask, ctx),
        }
    }

    fn eval_lowered_ops(
        &mut self, node: &LoweredNode, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        match node {
            LoweredNode::Cast { input, plan } => self.eval_cast_node(input, plan, batch, mask, ctx),
            LoweredNode::Unary { op, kernel, input, .. } => self.eval_unary_node(*op, kernel.as_ref(), input, batch, mask, ctx),
            LoweredNode::Binary { op: BinaryOp::Concat, kernel, left, right, .. } => self.eval_concat_node(kernel, left, right, batch, mask, ctx),
            LoweredNode::Binary { op, kernel, left, right, .. } => self.eval_binary_node(*op, kernel, left, right, batch, mask, ctx),
            _ => self.eval_lowered_containers(node, batch, mask, ctx),
        }
    }

    fn eval_lowered_containers(
        &mut self, node: &LoweredNode, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        match node {
            LoweredNode::Field { input, name, .. } => self.eval_field(input, name, batch, mask, ctx),
            LoweredNode::Subscript { input, index, base, .. } => self.eval_subscript_node(input, index, *base, batch, mask, ctx),
            _ => self.eval_lowered_construction(node, batch, mask, ctx),
        }
    }

    fn eval_lowered_construction(
        &mut self, node: &LoweredNode, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        match node {
            LoweredNode::List { items, .. } => self.eval_list_node(items, batch, mask, ctx),
            LoweredNode::Struct { fields, .. } => self.eval_struct_node(fields, batch, mask, ctx),
            LoweredNode::RowCopy { columns, .. } => self.eval_row_copy_node(columns, batch, mask, ctx),
            _ => self.eval_lowered_predicate(node, batch, mask, ctx),
        }
    }

    fn eval_lowered_predicate(
        &mut self, node: &LoweredNode, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        match node {
            LoweredNode::TextScore { column, analyzer, args, .. } => self.eval_text_score_node(*column, analyzer, args, batch, mask, ctx),
            LoweredNode::Selection(sel) => self.eval_selection(sel, batch, mask, ctx),
            LoweredNode::Like { input, pattern, escape, case_insensitive, negated, .. } => {
                self.eval_like_node(input, pattern, *escape, *case_insensitive, *negated, batch, mask, ctx)
            }
            _ => Err(row_missing()),
        }
    }

    fn eval_column_node(&self, index: usize, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        let mut out = Vec::with_capacity(mask.len());
        for (i, row) in mask.iter().enumerate() {
            if run_step::cancellation_check_due(i) { ctx.check_cancelled()?; }
            out.push(batch.read_cell(index, row, ctx)?);
        }
        Ok(out)
    }

    fn eval_correlated_node(&self, depth: usize, id: rtdb_plan::ColumnId, mask: &RowMask) -> Result<Vec<Value>> {
        let value = self.parameters.correlated_value(depth, id)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::MISSING_CORRELATED_COLUMN, "Correlated row is unavailable"))?;
        Ok(vec![value; mask.len()])
    }

    fn eval_text_score_node(
        &mut self, column: rtdb_plan::ColumnId, analyzer: &str, args: &[ProgramNode],
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let [document, probe] = args else { return Err(text_score_arity()); };
        let documents = self.eval_node_masked(document, batch, mask, ctx)?;
        let probes = self.eval_node_masked(probe, batch, mask, ctx)?;
        documents.iter().zip(&probes).map(|(doc, query)| eval_one_text_score(column, analyzer, doc, query, ctx)).collect()
    }

    fn eval_cast_node(
        &mut self, input: &ProgramNode, plan: &rtdb_lang::CastPlan, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let vals = self.eval_node_masked(input, batch, mask, ctx)?;
        let mut out = Vec::with_capacity(vals.len());
        for (i, v) in vals.iter().enumerate() {
            if run_step::cancellation_check_due(i) { ctx.check_cancelled()?; }
            out.push(plan.apply_value(v, ctx)?);
        }
        Ok(out)
    }

    fn eval_unary_node(
        &mut self, op: UnaryOp, kernel: Option<&BoundOperator<1>>, input: &ProgramNode,
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        if let Some(value) = unary_static_predicate(op, input) { return Ok(vec![Value::Bool(value); mask.len()]); }
        if op == UnaryOp::IsTrue && conjuncts(input).is_some() { return Ok(vec![Value::Bool(self.passes(input, batch, ctx)?)]); }
        let vals = self.eval_node_masked(input, batch, mask, ctx)?;
        let mut out = Vec::with_capacity(vals.len());
        for v in &vals { out.push(self.eval_unary(op, kernel, v, ctx)?); }
        Ok(out)
    }

    fn eval_concat_node(
        &mut self, kernel: &BoundOperator<2>, left: &ProgramNode, right: &ProgramNode,
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        if unknown_as_written(left, right) { return Ok(vec![Value::Null; mask.len()]); }
        let left = self.eval_node_masked(left, batch, mask, ctx)?;
        let rows = present_rows(mask, &left);
        let right = self.eval_node_masked(right, batch, &rows, ctx)?;
        self.concat_rows(kernel, left, right, ctx)
    }

    fn concat_rows(&mut self, kernel: &BoundOperator<2>, left: Vec<Value>, right: Vec<Value>, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        let mut right = right.into_iter();
        left.into_iter().map(|left| {
            ctx.check_cancelled()?;
            if is_null(&left) { return Ok(Value::Null); }
            let right = right.next().ok_or_else(row_missing)?;
            if is_null(&right) { return Ok(Value::Null); }
            self.eval_binary(kernel, &[left, right], ctx)
        }).collect()
    }

    fn eval_binary_node(
        &mut self, op: BinaryOp, kernel: &BoundOperator<2>, left: &ProgramNode, right: &ProgramNode,
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        if self.binary_is_literal_null(op, left, right) { return Ok(vec![Value::Null; mask.len()]); }
        let (lvals, rvals) = if op.relation().is_some() && asks_right_first(left, right) {
            let right = self.eval_node_masked(right, batch, mask, ctx)?;
            let left = self.eval_selected(left, batch, mask, &right, |value| !is_null(value), ctx)?;
            (left, right)
        } else {
            (self.eval_node_masked(left, batch, mask, ctx)?, self.eval_node_masked(right, batch, mask, ctx)?)
        };
        self.binary_rows(kernel, lvals, rvals, ctx)
    }

    fn binary_rows(&mut self, kernel: &BoundOperator<2>, lvals: Vec<Value>, rvals: Vec<Value>, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        let mut out = Vec::with_capacity(lvals.len());
        for (i, (l, r)) in lvals.into_iter().zip(rvals).enumerate() {
            if run_step::cancellation_check_due(i) { ctx.check_cancelled()?; }
            out.push(self.eval_binary(kernel, &[l, r], ctx)?);
        }
        Ok(out)
    }

    fn eval_subscript_node(
        &mut self, input: &ProgramNode, index: &ProgramNode, base: SubscriptBase,
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let offset = subscript_offset(base);
        if subscript_is_null(input, index, offset) { return Ok(vec![Value::Null; mask.len()]); }
        let containers = self.eval_node_masked(input, batch, mask, ctx)?;
        let indices = self.eval_node_masked(index, batch, mask, ctx)?;
        containers.iter().zip(&indices).map(|(container, index)| subscript_value(container, index, offset)).collect()
    }

    fn eval_list_node(&mut self, items: &[ProgramNode], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        let mut evaluated = Vec::with_capacity(items.len());
        for item in items { evaluated.push(self.eval_node_masked(item, batch, mask, ctx)?); }
        let mut out = Vec::with_capacity(mask.len());
        for row_pos in 0..mask.len() {
            let mut row_items = Vec::with_capacity(evaluated.len());
            for col in &evaluated { row_items.push(value_at(col, row_pos)?); }
            out.push(Value::List(ListValue::from(row_items)));
        }
        Ok(out)
    }

    fn eval_struct_node(&mut self, fields: &[(String, ProgramNode)], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        let mut evaluated = Vec::with_capacity(fields.len());
        for (name, field_node) in fields { evaluated.push((name.as_str(), self.eval_node_masked(field_node, batch, mask, ctx)?)); }
        let mut out = Vec::with_capacity(mask.len());
        for row_pos in 0..mask.len() {
            let mut map = StructFields::with_capacity(evaluated.len());
            for (name, col) in &evaluated { map.insert((*name).to_owned(), value_at(col, row_pos)?); }
            out.push(Value::Struct(map));
        }
        Ok(out)
    }

    fn eval_row_copy_node(
        &self, columns: &[(usize, String, LogicalType)], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let mut out = Vec::with_capacity(mask.len());
        for (i, row) in mask.iter().enumerate() {
            if run_step::cancellation_check_due(i) { ctx.check_cancelled()?; }
            let mut map = StructFields::with_capacity(columns.len());
            for (col_idx, name, _) in columns { map.insert(name.clone(), batch.read_cell(*col_idx, row, ctx)?); }
            out.push(Value::Struct(map));
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_like_node(
        &mut self, input: &ProgramNode, pattern: &LikePattern, escape: Option<char>,
        case_insensitive: bool, negated: bool, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let pattern_null = matches!(pattern, LikePattern::Dynamic(p) if is_null_literal(p));
        if run_step::like_dynamic_null_short_circuit(pattern_null, selects_payload(input)) {
            return Ok(vec![Value::Null; mask.len()]);
        }
        let inputs = self.eval_node_masked(input, batch, mask, ctx)?;
        match pattern {
            LikePattern::Compiled(re) => eval_like_compiled(&inputs, re, negated),
            LikePattern::Dynamic(pat_node) => self.eval_like_dynamic(&inputs, pat_node, escape, case_insensitive, negated, batch, mask, ctx),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_like_dynamic(
        &mut self, inputs: &[Value], pat_node: &ProgramNode, escape: Option<char>, case_insensitive: bool,
        negated: bool, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let selecting = selects_payload(pat_node);
        let rows = RowMask::Indices(mask.iter().zip(inputs).filter_map(|(row, value)| run_step::needs_pattern(selecting, is_null(value)).then_some(row)).collect());
        let patterns = self.eval_node_masked(pat_node, batch, &rows, ctx)?;
        Self::match_patterns(inputs, &patterns, selecting, escape, case_insensitive, negated, ctx)
    }

    fn match_patterns(
        inputs: &[Value], patterns: &[Value], selecting: bool, escape: Option<char>,
        case_insensitive: bool, negated: bool, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let mut patterns = patterns.iter();
        let mut programs = LikePatterns::new(escape, case_insensitive, ctx.allocation);
        let mut out = Vec::with_capacity(inputs.len());
        for input in inputs {
            let pattern = run_step::needs_pattern(selecting, is_null(input)).then(|| patterns.next().ok_or_else(row_missing)).transpose()?;
            out.push(eval_one_dynamic_like(input, pattern, &mut programs, case_insensitive, negated)?);
        }
        Ok(out)
    }

    fn eval_regex_predicate(
        &mut self,
        args: &[ProgramNode],
        batch: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        use rtdb_lang::errors;

        let [text, pattern, flag] = args else {
            return Err(Anomaly::from_code(errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires text, pattern and flags"));
        };
        let mut result = vec![Value::Null; mask.len()];
        if args.iter().any(is_null_literal) { return Ok(result); }
        let rows = self.regex_active_rows(flag, batch, mask, ctx)?;
        let wanted = RowMask::Indices(rows.iter().map(|&(_, row)| row).collect());
        let patterns = self.eval_node_masked(pattern, batch, &wanted, ctx)?;
        let (compiled, matched) = compile_regex_rows(rows, &patterns, regex_literal_flags(flag), ctx)?;
        self.apply_regex_matches(text, matched, &compiled, &mut result, batch, ctx)?;
        Ok(result)
    }

    fn regex_active_rows(
        &mut self, flag: &ProgramNode, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<(usize, usize)>> {
        let selected_flags = selects_payload(flag).then(|| self.eval_node_masked(flag, batch, mask, ctx)).transpose()?;
        Ok(match &selected_flags {
            Some(flags) => mask.iter().enumerate().zip(flags).filter_map(|(row, flag)| (!is_null(flag)).then_some(row)).collect(),
            None => mask.iter().enumerate().collect(),
        })
    }

    fn apply_regex_matches(
        &mut self, text: &ProgramNode, matched: Vec<(usize, usize, &str)>,
        compiled: &BTreeMap<&str, rtdb_lang::regex::RegexProgram>, result: &mut [Value],
        batch: EvalInput<'_>, ctx: &EvalContext<'_>,
    ) -> Result<()> {
        let wanted = RowMask::Indices(matched.iter().map(|&(_, row, _)| row).collect());
        for ((position, _, pattern), text) in matched.into_iter().zip(self.eval_node_masked(text, batch, &wanted, ctx)?) {
            *result.get_mut(position).ok_or_else(row_missing)? = match text {
                Value::Utf8(text) => Value::Bool(compiled.get(pattern).ok_or_else(row_missing)?.is_match(&text)),
                Value::Null | Value::Undefined => Value::Null,
                _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires text input")),
            };
        }
        Ok(())
    }

    fn eval_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        Ok(self.eval_named_field(node, name, input, mask, ctx)?.into_iter().map(|value| value.map_or(Value::Null, |v| v)).collect())
    }

    fn eval_named_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Option<Value>>> {
        if Self::scalar_without_payload(node) {
            return Ok(vec![None; mask.len()]);
        }
        if let Some([base, updates]) = patch_fields_args(node)? {
            let base = self.eval_patch_field(base, name, input, mask, ctx)?;
            let updates = self.eval_patch_field(updates, name, input, mask, ctx)?;
            return Ok(base.into_iter().zip(updates).map(|(old, new)| new.or(old)).collect());
        }
        Ok(self.eval_node_masked(node, input, mask, ctx)?.into_iter().map(|record| match record {
            Value::Struct(fields) => fields.get(name).cloned(),
            _ => None,
        }).collect())
    }

    /// The field of a record that a PATCH reads, or `None` where the record does not name it: a null that it names is one.
    fn scalar_without_payload(node: &ProgramNode) -> bool {
        matches!(node.data_type(), LogicalType::Scalar(_)) && !selects_payload(node)
    }

    fn eval_patch_field(&mut self, node: &ProgramNode, name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vec<Option<Value>>> {
        let ProgramNode::Lowered(LoweredNode::Struct { fields, .. }) = unwrap_run_const(node) else {
            return self.eval_named_field(node, name, input, mask, ctx);
        };
        let selected = self.patch_members(fields, name, input, mask, ctx)?;
        Ok(selected.map_or_else(|| vec![None; mask.len()], |values| values.into_iter().map(Some).collect()))
    }

    fn is_list_node(value: &ProgramNode) -> bool {
        matches!(unwrap_run_const(value), ProgramNode::Lowered(LoweredNode::List { .. }))
    }

    fn patch_members(
        &mut self, fields: &[(String, ProgramNode)], name: &str, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Option<Vec<Value>>> {
        let mut selected = None;
        for (field, value) in fields {
            let named = field == name;
            let list = Self::is_list_node(value);
            if run_step::reads_patch_member(named, list) {
                let values = self.eval_node_masked(value, input, mask, ctx)?;
                if named { selected = Some(values); }
            }
        }
        Ok(selected)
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
        if let Some(early) = self.eval_call_special(policy, args, batch, mask, ctx)? {
            return Ok(early);
        }
        if let Some(nulls) = self.eval_call_literal_nulls(policy, args, batch, mask, ctx)? {
            return Ok(nulls);
        }
        let eval_args = self.eval_call_arguments(policy.order, args, batch, mask, ctx)?;
        self.eval_call_dispatch(dispatch, &eval_args, args.len(), result_type, mask.len(), ctx)
    }

    fn eval_call_special(
        &mut self, policy: rtdb_lang::kernel::EvaluationPolicy, args: &[ProgramNode],
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Option<Vec<Value>>> {
        match policy.access {
            OperandAccess::Array(access) => self.eval_array_call(access, args, batch, mask, ctx).transpose(),
            OperandAccess::NullIf => self.eval_call_nullif(args, batch, mask, ctx),
            OperandAccess::RegexPatternFirst => self.eval_regex_predicate(args, batch, mask, ctx).map(Some),
            _ => self.eval_call_null_access(policy.access, args, batch, mask, ctx),
        }
    }

    fn eval_call_null_access(
        &mut self, access: OperandAccess, args: &[ProgramNode], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Option<Vec<Value>>> {
        match access {
            OperandAccess::NullOrdering { first } => self.eval_call_null_ordering(first, args, batch, mask, ctx),
            _ => Ok(static_null_value(access, args).map(|value| vec![value; mask.len()])),
        }
    }

    fn eval_call_nullif(
        &mut self, args: &[ProgramNode], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Option<Vec<Value>>> {
        let [left, right] = args else { return Ok(None); };
        let mut values = self.eval_node_masked(left, batch, mask, ctx)?;
        let rows = present_rows(mask, &values);
        let right = self.eval_node_masked(right, batch, &rows, ctx)?;
        for (value, right) in values.iter_mut().filter(|value| !is_null(value)).zip(right) {
            if sql_eq_true(value, &right, ctx)? { *value = Value::Null; }
        }
        Ok(Some(values))
    }

    fn eval_call_null_ordering(
        &mut self, first: bool, args: &[ProgramNode], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Option<Vec<Value>>> {
        let [left, right] = args else { return Ok(None); };
        let Some((other, null_is_left)) = column::calls::null_operand(left, right) else { return Ok(None); };
        let nonnull = run_step::null_ordering_nonnull_sign(null_is_left, first);
        if run_step::null_ordering_static_known(selects_payload(other), other.data_type().nullable(), *other.data_type() == LogicalType::Nothing) {
            return Ok(Some(vec![Value::I32(nonnull); mask.len()]));
        }
        let values = self.eval_node_masked(other, batch, mask, ctx)?.into_iter()
            .map(|value| Value::I32(if is_null(&value) { 0 } else { nonnull })).collect();
        Ok(Some(values))
    }

    fn eval_call_literal_nulls(
        &mut self, policy: rtdb_lang::kernel::EvaluationPolicy, args: &[ProgramNode],
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Option<Vec<Value>>> {
        if let Some(end) = column::calls::evaluated_for_null(policy, args) {
            self.eval_payload_args(args, end, batch, mask, ctx)?;
            return Ok(Some(vec![Value::Null; mask.len()]));
        }
        if policy.access == OperandAccess::ParameterEntityId {
            return self.eval_call_entity_id(args, mask.len(), ctx);
        }
        Ok(None)
    }

    fn eval_payload_args(
        &mut self, args: &[ProgramNode], limit: usize, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<()> {
        for arg in args.iter().take(limit).filter(|arg| selects_payload(arg)) {
            self.eval_node_masked(arg, batch, mask, ctx)?;
        }
        Ok(())
    }

    fn eval_call_entity_id(&self, args: &[ProgramNode], len: usize, ctx: &EvalContext<'_>) -> Result<Option<Vec<Value>>> {
        let [ProgramNode::Lowered(LoweredNode::Parameter { index, .. })] = args else { return Ok(None); };
        let Some((cell, _)) = self.parameters.parameter_arrow_cell(*index) else { return Ok(None); };
        let Ok(id) = rtdb_columnar::read_execution_entity_id_as(None, cell.field, cell.array, cell.row) else { return Ok(None); };
        let Some(id) = id else { return Ok(Some(vec![Value::Null; len])); };
        Self::entity_handles(id, len, ctx).map(Some)
    }

    fn entity_handles(id: rtdb_columnar::EntityIdRef<'_>, len: usize, ctx: &EvalContext<'_>) -> Result<Vec<Value>> {
        let mut integer = [0; 8];
        let (tag, payload) = id.handle_parts(&mut integer);
        let bytes = rtdb_budget::allocation::checked_add(payload.len(), 1)?;
        ctx.allocation.reserve(rtdb_budget::allocation::checked_mul(bytes, len)?)?;
        let mut handle = Vec::with_capacity(bytes);
        handle.push(tag);
        handle.extend_from_slice(payload);
        Ok(vec![Value::Binary(handle); len])
    }

    fn eval_call_arguments(
        &mut self, order: ArgumentOrder, args: &[ProgramNode], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        match (order, args) {
            (ArgumentOrder::FiniteFirst, [input, scale]) => {
                let input = self.eval_node_masked(input, batch, mask, ctx)?;
                let scale = self.eval_selected(scale, batch, mask, &input, |v| rtdb_storage_encoding::numeric::number(v).is_some_and(f64::is_finite), ctx)?;
                Ok(vec![input, scale])
            }
            (ArgumentOrder::PresentSecond, [base, input]) => {
                let input = self.eval_node_masked(input, batch, mask, ctx)?;
                let base = self.eval_selected(base, batch, mask, &input, |v| !is_null(v), ctx)?;
                Ok(vec![base, input])
            }
            _ => self.remaining_arguments(order, args, batch, mask, ctx),
        }
    }

    fn remaining_arguments(
        &mut self, order: ArgumentOrder, args: &[ProgramNode], batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        match (order, args) {
            (ArgumentOrder::IntervalOriginSource, [stride, source, origin @ ..]) => {
                self.eval_call_interval_origin(stride, source, origin.first(), batch, mask, ctx)
            }
            (ArgumentOrder::DeferNonNullCast, [left, right]) => self.eval_call_defer_cast(left, right, batch, mask, ctx),
            _ => args.iter().map(|arg| self.eval_node_masked(arg, batch, mask, ctx)).collect(),
        }
    }

    fn eval_call_interval_origin(
        &mut self, stride: &ProgramNode, source: &ProgramNode, origin: Option<&ProgramNode>,
        batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        let strides = self.eval_node_masked(stride, batch, mask, ctx)?;
        let origins = origin.map(|origin| self.eval_node_masked(origin, batch, mask, ctx)).transpose()?;
        let (mut positions, mut rows) = (Vec::new(), Vec::new());
        for ((position, row), stride) in mask.iter().enumerate().zip(&strides) {
            let origin_null = origins.as_ref().map(|o| o.get(position).ok_or_else(row_missing)).transpose()?.is_some_and(is_null);
            if run_step::interval_origin_row_active(is_null(stride), origin_null) {
                positions.push(position);
                rows.push(row);
            }
        }
        let sources = spread(mask.len(), &positions, self.eval_node_masked(source, batch, &RowMask::Indices(rows), ctx)?)?;
        let mut eval_args = vec![strides, sources];
        eval_args.extend(origins);
        Ok(eval_args)
    }

    fn eval_call_defer_cast(
        &mut self, left: &ProgramNode, right: &ProgramNode, batch: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        let left_first = run_step::defer_nonnull_cast_left_first(is_nonnull_cast(left), is_nonnull_cast(right));
        let (first, second) = if left_first { (left, right) } else { (right, left) };
        let first_values = self.eval_node_masked(first, batch, mask, ctx)?;
        let second_values = if is_nonnull_cast(second) {
            self.eval_selected(second, batch, mask, &first_values, |value| !is_null(value), ctx)?
        } else {
            self.eval_node_masked(second, batch, mask, ctx)?
        };
        Ok(if left_first { vec![first_values, second_values] } else { vec![second_values, first_values] })
    }

    fn eval_call_dispatch(
        &self, dispatch: &ComputeDispatch, eval_args: &[Vec<Value>], arity: usize,
        result_type: &LogicalType, n: usize, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let mut out = Vec::with_capacity(n);
        let mut row_args = Vec::with_capacity(arity);
        match dispatch {
            ComputeDispatch::Single(handle) => {
                let ov = self.catalog.compute_overload(*handle)?;
                for row_pos in 0..n {
                    fill_row_args(row_pos, eval_args, &mut row_args, ctx)?;
                    out.push(ov.kernel.eval_row(&row_args, result_type, ctx)?);
                }
            }
            ComputeDispatch::PerLeg(legs) => {
                for row_pos in 0..n {
                    fill_row_args(row_pos, eval_args, &mut row_args, ctx)?;
                    let handle = self.catalog.compute_leg(legs, &row_args)?;
                    out.push(self.catalog.compute_overload(handle)?.kernel.eval_row(&row_args, result_type, ctx)?);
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
        let one = |value| vec![value];
        match selection {
            SelectionNode::Case { branches, otherwise, .. } | SelectionNode::SimpleCase { branches, otherwise, .. } =>
                self.case_values(selection, branches, otherwise, input, mask, ctx),
            SelectionNode::And { left, right, .. } | SelectionNode::Or { left, right, .. } =>
                self.selection_predicate(selection, left, right, input, mask, ctx).map(one),
            SelectionNode::Coalesce { items, .. } | SelectionNode::In { values: items, .. } =>
                self.select_items(selection, items, input, mask, ctx).map(one),
            SelectionNode::Between { operand, low, high, symmetric, order, .. } =>
                self.eval_between(operand, low, high, *symmetric, *order, input, mask, ctx).map(one),
        }
    }

    fn select_items(
        &mut self, selection: &SelectionNode, items: &[ProgramNode],
        input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        if let SelectionNode::In { input: target, negated, .. } = selection {
            return self.eval_in_list(target, items, *negated, input, mask, ctx);
        }
        self.eval_coalesce(items, input, mask, ctx)
    }

    fn case_values(
        &mut self, selection: &SelectionNode, branches: &[(ProgramNode, ProgramNode)], otherwise: &ProgramNode,
        input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        if let SelectionNode::SimpleCase { operand, .. } = selection {
            return self.eval_simple_case(operand, branches, otherwise, input, mask, ctx).map(|value| vec![value]);
        }
        let branch = self.selected_case_branch(branches, otherwise, input, mask, ctx)?;
        self.eval_node_masked(branch, input, mask, ctx)
    }

    fn selection_predicate(
        &mut self, selection: &SelectionNode, left: &ProgramNode, right: &ProgramNode,
        input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        self.eval_logical_binary(matches!(selection, SelectionNode::And { .. }), left, right, input, mask, ctx)
    }

    fn eval_one_value(&mut self, node: &ProgramNode, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Value> {
        self.eval_node_masked(node, input, mask, ctx)?.pop().ok_or_else(row_missing)
    }

    fn eval_simple_case(
        &mut self, operand: &ProgramNode, branches: &[(ProgramNode, ProgramNode)], otherwise: &ProgramNode,
        input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let operand = self.eval_one_value(operand, input, mask, ctx)?;
        let mut selected = otherwise;
        if !is_null(&operand) {
            for (candidate, payload) in branches {
                let value = self.eval_one_value(candidate, input, mask, ctx)?;
                if sql_eq_true(&operand, &value, ctx)? { selected = payload; break; }
            }
        }
        self.eval_one_value(selected, input, mask, ctx)
    }

    fn eval_coalesce(&mut self, items: &[ProgramNode], input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Value> {
        for item in items {
            let evaluated = self.eval_one_value(item, input, mask, ctx)?;
            if !is_null(&evaluated) { return Ok(evaluated); }
        }
        Ok(Value::Null)
    }

    fn eval_logical_binary(
        &mut self, and: bool, left: &ProgramNode, right: &ProgramNode,
        input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let message = if and { "AND requires boolean operands" } else { "OR requires boolean operands" };
        let lhs = of_a_row(self.eval_one_value(left, input, mask, ctx).and_then(|v| boolean_operand(&v, message)))?;
        truth::joined(and, lhs, || of_a_row(self.eval_one_value(right, input, mask, ctx).and_then(|v| boolean_operand(&v, message))))?
            .map(truth_value)
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_between(
        &mut self, operand: &ProgramNode, low: &ProgramNode, high: &ProgramNode, symmetric: bool,
        order: PredicateOrder, input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let mut subject = Subject::new(operand);
        let mut value = |node: &ProgramNode| self.eval_one_value(node, input, mask, ctx);
        let mut range = |lo: &ProgramNode, hi: &ProgramNode| -> Result<Result<Option<bool>>> {
            let lower = subject.compared(lo, &mut value, |a, b| ordered(order, a, b, Relation::GtEq, ctx))?;
            truth::joined(true, lower, || subject.compared(hi, &mut value, |a, b| ordered(order, a, b, Relation::LtEq, ctx)))
        };
        let mut within = range(low, high)?;
        if symmetric { within = truth::joined(false, within, || range(high, low))?; }
        Ok(truth_value(within?))
    }

    fn eval_in_list(
        &mut self, target: &ProgramNode, values: &[ProgramNode], negated: bool,
        input: EvalInput<'_>, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let mut subject = Subject::new(target);
        let mut value = |node: &ProgramNode| self.eval_one_value(node, input, mask, ctx);
        let mut listed: Result<Option<bool>> = Ok(Some(false));
        for candidate in values {
            listed = truth::joined(false, listed, || subject.compared(candidate, &mut value, |a, b| membership_comparison(a, b, ctx)))?;
        }
        let listed = listed?;
        Ok(truth_value(if negated { truth::not(listed) } else { listed }))
    }

}

fn conjunct_outcome(result: &Result<bool>) -> ConjunctOutcome {
    match result {
        Ok(value) => run_step::conjunct_value(*value),
        Err(error) => run_step::conjunct_failure(is_of_a_row(error)),
    }
}

fn eval_one_text_score(
    column: rtdb_plan::ColumnId, analyzer: &str, document: &Value, probe: &Value, ctx: &EvalContext<'_>,
) -> Result<Value> {
    let Value::Utf8(document) = document else { return Ok(Value::Null); };
    let Value::Utf8(probe) = probe else {
        return if is_null(probe) { Ok(Value::Null) } else {
            Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "SEARCH_SCORE query must be a string"))
        };
    };
    let scores = ctx.text_scores.ok_or_else(|| Anomaly::from_code(rtdb_lang::errors::REQUIRES_INDEX, "SEARCH_SCORE requires admitted text statistics"))?;
    Ok(Value::F64(scores.score(column.0, probe, analyzer, document)?))
}

fn eval_like_compiled(inputs: &[Value], re: &rtdb_lang::like::LikeProgram, negated: bool) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(inputs.len());
    for v in inputs {
        match v {
            Value::Null | Value::Undefined => out.push(Value::Null),
            Value::Utf8(text) => out.push(Value::Bool(run_step::like_apply_negation(re.is_match(text), negated))),
            _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "LIKE requires text operand")),
        }
    }
    Ok(out)
}

fn eval_one_dynamic_like(
    input: &Value, pattern: Option<&Value>, programs: &mut LikePatterns<'_>, case_insensitive: bool, negated: bool,
) -> Result<Value> {
    if is_null(input) || pattern.is_none_or(is_null) { return Ok(Value::Null); }
    let matched = match_like(input, pattern, programs, case_insensitive)?;
    Ok(Value::Bool(run_step::like_apply_negation(matched, negated)))
}

fn match_like(input: &Value, pattern: Option<&Value>, programs: &mut LikePatterns<'_>, case_insensitive: bool) -> Result<bool> {
    match (input, pattern) {
        (Value::Utf8(text), Some(Value::Utf8(pattern))) => Ok(programs.compiled(pattern)?.ok_or_else(dangling_escape)?.is_match(text)),
        (Value::Binary(text), Some(Value::Binary(pattern))) if !case_insensitive => Ok(rtdb_lang::regex::bytes_like(text, pattern)),
        _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "LIKE requires matching text or binary operands")),
    }
}

fn regex_literal_flags(flag: &ProgramNode) -> &str {
    match flag {
        ProgramNode::Lowered(LoweredNode::Literal { value: Value::Utf8(flags), .. }) => flags.as_str(),
        _ => "",
    }
}

type CompiledRegexes<'a> = (BTreeMap<&'a str, rtdb_lang::regex::RegexProgram>, Vec<(usize, usize, &'a str)>);

fn regex_pattern(pattern: &Value) -> Result<Option<&String>> {
    match pattern {
        Value::Utf8(text) => Ok(Some(text)),
        Value::Null | Value::Undefined => Ok(None),
        _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "LIKE_REGEX requires a text pattern")),
    }
}

fn compile_regex_rows<'a>(
    rows: Vec<(usize, usize)>, patterns: &'a [Value], flags: &str, ctx: &EvalContext<'_>,
) -> Result<CompiledRegexes<'a>> {
    let mut compiled = BTreeMap::<&str, rtdb_lang::regex::RegexProgram>::new();
    let mut matched = Vec::new();
    for ((position, row), pattern) in rows.into_iter().zip(patterns) {
        let Some(pattern) = regex_pattern(pattern)? else { continue; };
        if let std::collections::btree_map::Entry::Vacant(entry) = compiled.entry(pattern.as_str()) {
            entry.insert(rtdb_lang::regex::RegexProgram::compile(pattern, flags, ctx.allocation)?);
        }
        matched.push((position, row, pattern.as_str()));
    }
    Ok((compiled, matched))
}

fn patch_fields_args(node: &ProgramNode) -> Result<Option<[&ProgramNode; 2]>> {
    let (dispatch, args) = match unwrap_run_const(node) {
        ProgramNode::Lowered(LoweredNode::Call { dispatch, args, .. })
        | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, .. }) => (dispatch, args),
        _ => return Ok(None),
    };
    if !patchable(dispatch, args) {
        return Ok(None);
    }
    let [base, updates] = args.as_slice() else {
        return Err(Anomaly::from_code(rtdb_lang::errors::ARITY, "PATCH takes a record and its updates"));
    };
    Ok(Some([base, updates]))
}

fn patchable(dispatch: &ComputeDispatch, args: &[ProgramNode]) -> bool {
    dispatch.evaluation_policy().access == OperandAccess::PatchFields && args.iter().all(is_struct_or_null_arg)
}

fn is_struct_or_null_arg(arg: &ProgramNode) -> bool {
    arg.data_type() != &LogicalType::Nothing
        && arg.data_type().legs().iter().all(|ty| matches!(ty, LogicalType::Struct(_) | LogicalType::Null))
}

fn present_rows(mask: &RowMask, values: &[Value]) -> RowMask {
    RowMask::Indices(mask.iter().zip(values).filter_map(|(row, value)| (!is_null(value)).then_some(row)).collect())
}

fn static_null_value(access: OperandAccess, args: &[ProgramNode]) -> Option<Value> {
    match (access, args) {
        (OperandAccess::NumericType, [arg]) if !requires_numeric_payload(arg) => Some(Value::Null),
        (OperandAccess::NullEquality, [left, right]) => eval_call_null_equality(left, right),
        _ => None,
    }
}

fn eval_call_null_equality(left: &ProgramNode, right: &ProgramNode) -> Option<Value> {
    use column::calls::differs_from_null;
    (differs_from_null(left, right) || differs_from_null(right, left)).then_some(Value::Bool(true))
}

fn skipped_literal_null_index(policy: LiteralNull, args: &[ProgramNode]) -> Option<usize> {
    let limit = match policy {
        LiteralNull::Kernel | LiteralNull::SelectAll => return None,
        LiteralNull::SkipAll | LiteralNull::SelectBeforeFirst => args.len(),
        LiteralNull::SelectBeforePrefix(prefix) => prefix,
    };
    let first = args.iter().take(limit).position(is_null_literal)?;
    Some(run_step::payload_limit(policy == LiteralNull::SkipAll, first))
}

#[cfg(test)]
#[test]
fn only_null_arithmetic_probes_the_parameter_type() {
    use rtdb_plan::{Expr, Schema, parameters::ParameterIndex};

    struct Count(std::cell::Cell<usize>);
    impl ParameterValues for Count {
        fn parameter_value(&self, _: ParameterIndex) -> Result<Value> {
            panic!("a type probe must leave the payload alone")
        }

        fn parameter_type(&self, _: ParameterIndex) -> Option<LogicalType> {
            self.0.set(self.0.get() + 1);
            Some(LogicalType::Scalar(ScalarType::I64))
        }
    }

    let count = Count(std::cell::Cell::new(0));
    let program = Program::bind_builtin(&Expr::Literal(Value::Null), &Schema::default()).unwrap();
    let run = ProgramRun::with_builtins(&program, &count);
    let arg = ProgramNode::Lowered(LoweredNode::Parameter { index: ParameterIndex(0), data_type: LogicalType::Nothing });
    let null = ProgramNode::Lowered(LoweredNode::Literal { value: Value::Null, data_type: LogicalType::Null });
    assert!(!run.binary_is_literal_null(BinaryOp::Add, &arg, &arg));
    assert!(run.binary_is_literal_null(BinaryOp::Eq, &arg, &null));
    assert_eq!(count.0.get(), 0);
    assert!(run.binary_is_literal_null(BinaryOp::Multiply, &arg, &null));
    assert!(run.binary_is_literal_null(BinaryOp::Subtract, &null, &arg));
    assert_eq!(count.0.get(), 2);
}

#[cfg(test)]
#[test]
fn literal_null_stops_only_inside_the_selected_prefix() {
    let literal = |value: Value| ProgramNode::Lowered(LoweredNode::Literal { data_type: value.logical_type(), value });
    let args = [literal(Value::I32(1)), literal(Value::Undefined), literal(Value::Null)];
    let limit = |policy| skipped_literal_null_index(policy, &args);
    assert_eq!(limit(LiteralNull::SelectBeforePrefix(1)), None);
    assert_eq!(limit(LiteralNull::SelectBeforePrefix(2)), Some(1));
    assert_eq!(limit(LiteralNull::SelectBeforeFirst), Some(1));
    assert_eq!(limit(LiteralNull::SkipAll), Some(0));
    assert_eq!(limit(LiteralNull::SelectAll), None);
    assert_eq!(limit(LiteralNull::Kernel), None);
}

fn is_nonnull_cast(node: &ProgramNode) -> bool {
    matches!(node, ProgramNode::Lowered(LoweredNode::Cast { input, .. }) if !input.data_type().nullable())
}

fn fill_row_args(row_pos: usize, eval_args: &[Vec<Value>], row_args: &mut Vec<Value>, ctx: &EvalContext<'_>) -> Result<()> {
    if run_step::cancellation_check_due(row_pos) { ctx.check_cancelled()?; }
    row_args.clear();
    for col in eval_args { row_args.push(value_at(col, row_pos)?); }
    Ok(())
}

fn boolean_operand(value: &Value, message: &str) -> Result<Option<bool>> {
    match value {
        Value::Bool(value) => Ok(Some(*value)),
        Value::Null | Value::Undefined => Ok(None),
        _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, message)),
    }
}

/// `len` values, null but for each of `values` at its place in `positions`.
fn spread(len: usize, positions: &[usize], values: Vec<Value>) -> Result<Vec<Value>> {
    let rows = crate::pieces::spread(len, positions, values).ok_or_else(row_missing)?;
    Ok(rows.into_iter().map(|value| value.unwrap_or(Value::Null)).collect())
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
    run_step::unknown_as_written_decision(is_null_literal(left), is_null_literal(right), selects_payload(left))
}

/// Whether a comparison reads its right operand first, and the left one only beside a value.
fn asks_right_first(left: &ProgramNode, right: &ProgramNode) -> bool {
    run_step::asks_right_first_decision(selects_payload(left), selects_payload(right))
}

/// The operand of a BETWEEN or an IN. Each comparison of the written-out form reads it, and it is evaluated once for a row.
struct Subject<'a> { node: &'a ProgramNode, read: Option<Result<Value>> }

impl<'a> Subject<'a> {
    fn new(node: &'a ProgramNode) -> Self { Self { node, read: None } }

    fn eval_right_first(
        &self, other: &ProgramNode, value: &mut dyn FnMut(&ProgramNode) -> Result<Value>,
    ) -> Result<Result<Option<Value>>> {
        if !asks_right_first(self.node, other) { return Ok(Ok(None)); }
        match of_a_row(value(other))? {
            Ok(other) => Ok(Ok(Some(other))),
            Err(error) => Ok(Err(error)),
        }
    }

    fn read_subject(&mut self, value: &mut dyn FnMut(&ProgramNode) -> Result<Value>) -> Result<&Result<Value>> {
        if self.read.is_none() { self.read = Some(of_a_row(value(self.node))?); }
        self.read.as_ref().ok_or_else(row_missing)
    }

    /// What `subject <op> other` gives for the row, as if it were written out: it fails where a side that it reads fails.
    /// The outer error stops the query.
    fn compared(
        &mut self,
        other: &ProgramNode,
        value: &mut dyn FnMut(&ProgramNode) -> Result<Value>,
        compare: impl FnOnce(&Value, &Value) -> Result<Option<bool>>,
    ) -> Result<Result<Option<bool>>> {
        if unknown_as_written(self.node, other) { return Ok(Ok(None)); }
        let first = match self.eval_right_first(other, value)? {
            Ok(Some(v)) if is_null(&v) => return Ok(Ok(None)),
            Ok(v) => v,
            Err(error) => return Ok(Err(error)),
        };
        self.compare_after_first(other, first, value, compare)
    }

    fn compare_after_first(
        &mut self, other: &ProgramNode, first: Option<Value>,
        value: &mut dyn FnMut(&ProgramNode) -> Result<Value>,
        compare: impl FnOnce(&Value, &Value) -> Result<Option<bool>>,
    ) -> Result<Result<Option<bool>>> {
        let subject = match self.read_subject(value)? {
            Ok(subject) => subject,
            Err(error) => return Ok(Err(error.clone())),
        };
        let other = match first.map_or_else(|| of_a_row(value(other)), |v| Ok(Ok(v)))? {
            Ok(v) => v,
            Err(error) => return Ok(Err(error)),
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
    let observed = observed_type(values);
    choose_type(declared, observed, values.is_empty())
}

fn observed_type(values: &[Value]) -> LogicalType {
    if values.is_empty() {
        LogicalType::Nothing
    } else {
        LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>())
    }
}

fn choose_type(declared: &LogicalType, observed: LogicalType, empty: bool) -> LogicalType {
    let choice = run_step::normalize_output_choice(empty, *declared == LogicalType::Nothing, observed == *declared);
    match choice {
        OutputTypeChoice::Null => LogicalType::Null,
        OutputTypeChoice::Declared => declared.clone(),
        OutputTypeChoice::Observed => observed,
        OutputTypeChoice::Joined => declared.join(&observed),
    }
}

fn subscript_offset(base: SubscriptBase) -> i128 {
    run_step::subscript_offset_for(matches!(base, SubscriptBase::One))
}

fn subscript_is_null(input: &ProgramNode, index: &ProgramNode, offset: i128) -> bool {
    let out_of_bounds = matches!(index, ProgramNode::Lowered(LoweredNode::Literal { value, .. })
        if integer(value).is_some_and(|index| usize::try_from(index - offset).is_err()));
    run_step::subscript_static_null(out_of_bounds, matches!(input.data_type(), LogicalType::Scalar(_)), selects_payload(input))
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
    if is_null(container) { return Ok(Value::Null); }
    let Some(index) = subscript_index(index, offset, container.list_view().map_or(0, |list| list.len()))? else {
        return Ok(Value::Null);
    };
    Ok(indexed_value(container, index))
}

fn indexed_value(container: &Value, index: usize) -> Value {
    match container {
        Value::List(list) | Value::FixedSizeList(list) => list.view().get(index).map_or(Value::Null, |v| v.into_owned()),
        Value::Set(items) => items.get(index).map_or(Value::Null, Clone::clone),
        _ => Value::Null,
    }
}

fn statically_present(node: &ProgramNode) -> bool {
    let ty = node.data_type();
    run_step::null_ordering_static_known(selects_payload(node), ty.nullable(), *ty == LogicalType::Nothing)
}

fn requires_numeric_payload(node: &ProgramNode) -> bool {
    let ty = node.data_type();
    *ty == LogicalType::Nothing || selects_payload(node)
        || ty.any_scalar_leg(rtdb_lang::types::is_numeric_scalar)
}

fn unary_static_predicate(op: UnaryOp, input: &ProgramNode) -> Option<bool> {
    let ty = input.data_type();
    let kind = match op {
        UnaryOp::IsNull | UnaryOp::IsUnknown => UnaryPredKind::IsNullOrUnknown,
        UnaryOp::IsNotNull => UnaryPredKind::IsNotNull,
        UnaryOp::IsTrue | UnaryOp::IsFalse => UnaryPredKind::IsTrueOrFalse,
        UnaryOp::Not | UnaryOp::Negate | UnaryOp::BitNot => UnaryPredKind::Other,
    };
    run_step::unary_static_result(
        kind, *ty == LogicalType::Nothing, ty.nullable(), selects_payload(input), ty.contains_scalar(&ScalarType::Bool),
    )
}

impl ProgramRun<'_> {
    fn negate_truth(val: &Value) -> Result<Value> {
        match val {
            Value::Null | Value::Undefined | Value::Bool(_) => Ok(truth_value(truth::not(truth_of(val)))),
            _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "NOT requires a boolean operand")),
        }
    }

    fn test_presence(op: UnaryOp, val: &Value) -> Value {
        let test = if op == UnaryOp::IsNotNull { Definite::IsKnown } else { Definite::IsUnknown };
        Value::Bool(truth::tested(presence(val), test))
    }

    fn test_truth(op: UnaryOp, val: &Value) -> Value {
        let test = if op == UnaryOp::IsTrue { Definite::IsTrue } else { Definite::IsFalse };
        Value::Bool(truth::tested(truth_of(val), test))
    }

    fn eval_unary(
        &mut self,
        op: UnaryOp,
        bound: Option<&BoundOperator<1>>,
        val: &Value,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        match op {
            UnaryOp::IsNull | UnaryOp::IsUnknown | UnaryOp::IsNotNull => Ok(Self::test_presence(op, val)),
            UnaryOp::IsTrue | UnaryOp::IsFalse => Ok(Self::test_truth(op, val)),
            UnaryOp::Not => Self::negate_truth(val),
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
        args: &[Value; 2],
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        eval_bound_operator(bound, args, &mut self.late_binary, self.catalog, ctx)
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
