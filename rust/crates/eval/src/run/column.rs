//! Arrow execution for a page of active rows. Scalars remain broadcast operands until materialised.

use arrow_array::{Array, ArrayRef, BooleanArray, Datum, UInt32Array};
use arrow_schema::{DataType, Field};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{ChargedColumn, FundedColumn, kernel};
use rtdb_lang::{CastPlan, CastTarget, Operand, kernel::EvaluationPolicy};

use super::*;

pub(super) mod calls;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_step;
mod drawn;
mod nested;
mod scalars;
mod selection;
mod text;
use column_step::{LayoutPlan, MaterializeScalarPlan, OuterLayer, PredicatePlan, WidenSourceTag, WidenTargetTag};
pub(super) use drawn::Kept;
use scalars::evaluate_rows;
use selection::{SelectedPiece, filtered_mask, merge_vectors};

pub(super) struct Vector {
    pub(super) column: ChargedColumn,
    field: Arc<Field>,
    logical: LogicalType,
}

enum BatchValue {
    Scalar(Value),
    Array(Vector),
}

/// Keep the common arities inline from argument evaluation through the kernel's slice ABI.
enum KernelInputs<T> {
    Unary(T),
    Binary([T; 2]),
    Variadic(Vec<T>),
}

impl<T> KernelInputs<T> {
    fn try_map<'a, A>(args: &'a [A], mut read: impl FnMut(&'a A) -> Result<T>) -> Result<Self> {
        use column_step::KernelArgs;

        Ok(match column_step::kernel_args(args) {
            KernelArgs::Unary(one) => Self::Unary(read(one)?),
            KernelArgs::Binary(left, right) => Self::Binary([read(left)?, read(right)?]),
            KernelArgs::Variadic(args) => {
                let mut values = Vec::with_capacity(args.len());
                for arg in args { values.push(read(arg)?); }
                Self::Variadic(values)
            }
        })
    }

    fn as_slice(&self) -> &[T] {
        match self {
            Self::Unary(one) => std::slice::from_ref(one),
            Self::Binary(pair) => pair,
            Self::Variadic(values) => values,
        }
    }

    fn as_mut_slice(&mut self) -> &mut [T] {
        match self {
            Self::Unary(one) => std::slice::from_mut(one),
            Self::Binary(pair) => pair,
            Self::Variadic(values) => values,
        }
    }
}

/// An Arrow kernel borrows a column or broadcasts one funded cell.
enum KernelDatum<'a> {
    Column(&'a dyn Array),
    Scalar(FundedColumn),
}

impl Datum for KernelDatum<'_> {
    fn get(&self) -> (&dyn Array, bool) {
        match self {
            Self::Column(array) => (*array, false),
            Self::Scalar(column) => (column.array().as_ref(), true),
        }
    }
}

impl Vector {
    /// Nullability and run lengths leave the set of non-null outer types unchanged.
    fn outer_value_type(&self) -> &LogicalType {
        let mut ty = &self.logical;
        while let Some(value) = column_step::outer_child(match ty {
            LogicalType::Maybe(value) => OuterLayer::Maybe(value.as_ref()),
            LogicalType::RunEndEncoded { value, .. } => OuterLayer::RunEnd(value.as_ref()),
            LogicalType::List { element, .. } => OuterLayer::List(element.as_ref()),
            LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_)
            | LogicalType::Struct(_) | LogicalType::Union(_) => OuterLayer::Terminal,
        }) {
            ty = value;
        }
        ty
    }

    fn new(column: ChargedColumn, logical: LogicalType) -> Result<Self> {
        let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
        Ok(Self {
            column,
            field,
            logical,
        })
    }

    fn from_arrow(array: ArrayRef, ctx: &EvalContext<'_>) -> Result<Self> {
        let field = Field::new(
            "value",
            array.data_type().clone(),
            column_step::field_is_nullable(array.logical_null_count()),
        );
        let logical = rtdb_columnar::from_field(&field)?;
        Self::new(ChargedColumn::built(array, ctx.budget)?, logical)
    }

    fn conform(self, logical: LogicalType, ctx: &EvalContext<'_>) -> Result<Self> {
        let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
        let column = self.into_layout(&field, ctx)?;
        Ok(Self { column, field, logical })
    }

    fn into_layout(self, field: &Field, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
        match column_step::layout_plan(self.column.array().data_type() == field.data_type()) {
            LayoutPlan::Reuse => return Ok(self.column),
            LayoutPlan::Relayout => {}
        }
        let array = self.column.into_array();
        let bound = rtdb_columnar::arrow_relayout_bound(array.as_ref(), &self.field, field)?;
        let scratch = ctx.budget.reserve(bound)?;
        let (_, array) = rtdb_columnar::relayout_arrow_column(array, &self.field, field)?;
        drop(scratch);
        ChargedColumn::built(array, ctx.budget)
    }

    fn read(&self, row: usize) -> Result<Value> {
        rtdb_columnar::read_value_as(
            &self.logical,
            &self.field,
            self.column.array().as_ref(),
            row,
        )
    }

    fn take_positions(&self, positions: &[usize], ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
        let array = self.column.array();
        let bytes = column_step::pick_indices_bytes(positions.len(), size_of::<u32>())
            .ok_or_else(column_index_error)?;
        let _indices = ctx.budget.reserve(bytes)?;
        let indices = positions
            .iter()
            .copied()
            .map(u32::try_from)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| column_index_error())?;
        let funded = kernel::take_from_array(
            array.as_ref(),
            &UInt32Array::from(indices),
            ctx.budget,
        )?;
        ChargedColumn::from_funded(funded, ctx.budget)
    }

    fn pick(&self, positions: &[usize], ctx: &EvalContext<'_>) -> Result<Self> {
        let column = match positions.first().copied() {
            None => self.column.slice(0, 0)?,
            Some(first) if positions.iter().copied().eq(first..first + positions.len()) => {
                self.column.slice(first, positions.len())?
            }
            Some(_) => self.take_positions(positions, ctx)?,
        };
        Ok(Self {
            column,
            field: Arc::clone(&self.field),
            logical: self.logical.clone(),
        })
    }
}

impl BatchValue {
    fn into_one(self) -> Result<Value> {
        match self {
            Self::Scalar(value) => Ok(value),
            Self::Array(vector) => vector.read(0),
        }
    }

    /// Row kernels take a contiguous argument slice. Only column slots change after row zero.
    fn fill_arguments(inputs: &[Self], args: &mut [Value], row: usize) -> Result<()> {
        debug_assert_eq!(inputs.len(), args.len());
        for (input, arg) in inputs.iter().zip(args) {
            if column_step::refresh_argument(row, matches!(input, Self::Array(_))) {
                *arg = input.read(row)?;
            }
        }
        Ok(())
    }

    fn operand(&self) -> Operand<'_> {
        match self {
            Self::Scalar(value) => Operand::Constant(value),
            Self::Array(vector) => Operand::Column {
                array: vector.column.array().as_ref(),
                field: &vector.field,
                logical: Some(&vector.logical),
            },
        }
    }

    fn read(&self, row: usize) -> Result<Value> {
        match self {
            Self::Scalar(value) => Ok(value.clone()),
            Self::Array(vector) => vector.read(row),
        }
    }

    fn read_ref(&self, row: usize) -> Result<std::borrow::Cow<'_, Value>> {
        match self {
            Self::Scalar(value) => Ok(std::borrow::Cow::Borrowed(value)),
            Self::Array(vector) => vector.read(row).map(std::borrow::Cow::Owned),
        }
    }

    fn present(&self, len: usize) -> arrow_buffer::BooleanBuffer {
        match self {
            Self::Scalar(value) => {
                if is_null(value) {
                    arrow_buffer::BooleanBuffer::new_unset(len)
                } else {
                    arrow_buffer::BooleanBuffer::new_set(len)
                }
            }
            Self::Array(vector) => vector.column.array().logical_nulls().map_or_else(
                || arrow_buffer::BooleanBuffer::new_set(len),
                |nulls| nulls.into_inner(),
            ),
        }
    }

    fn pick(&self, positions: &[usize], ctx: &EvalContext<'_>) -> Result<Self> {
        match self {
            Self::Scalar(value) => Ok(Self::Scalar(value.clone())),
            Self::Array(vector) => Ok(Self::Array(vector.pick(positions, ctx)?)),
        }
    }

    fn materialize_scalar(
        value: Value,
        declared: &LogicalType,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<Vector> {
        let plan = column_step::materialize_scalar_plan(len);
        if plan == MaterializeScalarPlan::Empty {
            return build_values(&empty_type(declared), &[], ctx);
        }
        let observed = value.logical_type();
        let ty = declared.join(&observed);
        let scalar_type = if is_null(&value) { ty.clone() } else { observed };
        let single = rtdb_columnar::build_funded_column(&scalar_type, &[value], ctx.budget)?;
        let single = Vector::new(ChargedColumn::from_funded(single, ctx.budget)?, scalar_type)?;
        if plan == MaterializeScalarPlan::Single {
            return single.conform(ty, ctx);
        }
        Self::broadcast(single, ty, len, ctx)
    }

    fn broadcast(single: Vector, ty: LogicalType, len: usize, ctx: &EvalContext<'_>) -> Result<Vector> {
        let bytes = column_step::pick_indices_bytes(len, size_of::<u32>())
            .ok_or_else(column_index_error)?;
        let _indices = ctx.budget.reserve(bytes)?;
        let array = kernel::take_from_array(single.column.array().as_ref(), &UInt32Array::from(vec![0; len]), ctx.budget)?;
        let column = ChargedColumn::from_funded(array, ctx.budget)?;
        Vector { column, ..single }.conform(ty, ctx)
    }

    fn materialize(
        self,
        declared: &LogicalType,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<Vector> {
        match self {
            Self::Array(vector) => {
                let target = declared.join(&vector.logical);
                vector.conform(target, ctx)
            }
            Self::Scalar(value) => Self::materialize_scalar(value, declared, len, ctx),
        }
    }
}

fn ty_for_field(array: &ArrayRef, target: &LogicalType) -> Result<LogicalType> {
    let field = rtdb_columnar::to_field("value", target)?;
    let nullable = column_step::field_is_nullable(array.logical_null_count());
    if field.data_type() == array.data_type() {
        return Ok(if nullable {
            target.clone().maybe()
        } else {
            target.clone()
        });
    }
    rtdb_columnar::from_field(&Field::new("value", array.data_type().clone(), nullable))
}

fn empty_type(ty: &LogicalType) -> LogicalType {
    if *ty == LogicalType::Nothing {
        LogicalType::Null
    } else {
        ty.clone()
    }
}

fn column_index_error() -> Anomaly {
    Anomaly::from_code(
        crate::errors::COLUMN_INDEX,
        "Column or row index out of batch bounds",
    )
}

fn outside_type(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_columnar::errors::PAGE_OUTSIDE_DECLARED_TYPE, message)
}

impl ProgramRun<'_> {
    pub(super) fn evaluate_page(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<(ChargedColumn, Arc<Field>, LogicalType)> {
        self.open();
        let root = &self.program.root;
        let result_type = output_type(root, ctx);
        let result = self
            .eval_vector(root, batch, &RowMask::All(batch.len), ctx)?
            .materialize(&result_type, batch.len, ctx)?;
        Ok((result.column, result.field, result.logical))
    }

    pub(super) fn read_vector_one(
        &mut self, node: &ProgramNode, batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let value = self.eval_vector(node, batch, mask, ctx)?;
        ctx.check_cancelled()?;
        value.into_one()
    }

    pub(super) fn read_vector_values(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vec<Value>> {
        let value = self.eval_vector(node, batch, mask, ctx)?;
        (0..mask.len())
            .map(|row| {
                if column_step::read_vector_cancel_due(row) {
                    ctx.check_cancelled()?;
                }
                value.read(row)
            })
            .collect()
    }

    pub(super) fn evaluate_truth_page(
        &mut self,
        batch: &ColumnBatch,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        self.open();
        self.eval_vector(&self.program.root, batch, &RowMask::All(batch.len), ctx)?
            .boolean(batch.len, ctx, "Predicate must evaluate to a boolean")
    }

    fn eval_vector(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        ctx.check_cancelled()?;
        if mask.is_empty() {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        crate::nested(|| self.eval_vector_node(node, batch, mask, ctx))
    }

    fn eval_vector_run_const(
        &mut self,
        slot: RunConstSlot,
        inner: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if let Some(value) = self.ready(slot) {
            return Ok(BatchValue::Scalar(value.clone()));
        }
        let first = mask.iter().next().ok_or_else(row_missing)?;
        let value = self.eval_vector(inner, batch, &RowMask::One(first), ctx)?.into_one()?;
        self.settle(slot, value.clone());
        Ok(BatchValue::Scalar(value))
    }

    fn eval_vector_cast(
        &mut self,
        node: &ProgramNode,
        input: &ProgramNode,
        plan: &CastPlan,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let input = self.eval_vector(input, batch, mask, ctx)?;
        let vector = match &input {
            BatchValue::Scalar(value) => return plan.apply_value(value, ctx).map(BatchValue::Scalar),
            BatchValue::Array(vector) => vector,
        };
        let ty = output_type(node, ctx);
        if preserves_decimal(&vector.logical, &plan.target) {
            return Ok(input);
        }
        if let Some(array) = cast_widening(&input, plan, &ty, ctx)? {
            return Ok(BatchValue::Array(array));
        }
        Self::apply_vector_cast(&input, plan, &ty, mask.len(), ctx)
    }

    fn apply_vector_cast(
        input: &BatchValue, plan: &CastPlan, ty: &LogicalType, len: usize, ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if let Some(array) = plan.try_apply_arrow(input.operand(), len, ctx)? {
            let logical = ty_for_field(array.array(), ty)?;
            return Vector::new(array, logical).map(BatchValue::Array);
        }
        evaluate_rows(ty, len, ctx, |row| plan.apply_value(&input.read(row)?, ctx))
    }

    fn eval_vector_lowered_leaf(
        &mut self,
        node: &LoweredNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Option<Result<BatchValue>> {
        match node {
            LoweredNode::Column { index, data_type } => {
                Some(self.read_vector(batch, *index, data_type, mask, ctx).map(BatchValue::Array))
            }
            LoweredNode::Parameter { index, .. } => {
                Some(self.parameters.parameter_value(*index).map(BatchValue::Scalar))
            }
            LoweredNode::Correlated { depth, id, .. } => Some(
                self.parameters.correlated_value(*depth, *id).and_then(|v| {
                    v.map(BatchValue::Scalar).ok_or_else(|| {
                        Anomaly::from_code(crate::errors::MISSING_CORRELATED_COLUMN, "Correlated row is unavailable")
                    })
                }),
            ),
            _ => None,
        }
    }

    fn eval_vector_lowered_compound(
        &mut self,
        node: &LoweredNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Option<Result<BatchValue>> {
        match node {
            LoweredNode::Literal { value, .. } => Some(Ok(BatchValue::Scalar(value.clone()))),
            LoweredNode::Struct { fields, .. } => Some(self.eval_vector_struct(fields, batch, mask, ctx)),
            LoweredNode::RowCopy { columns, .. } => Some(self.eval_vector_row_copy(columns, batch, mask, ctx)),
            LoweredNode::List { items, .. } => Some(self.eval_vector_list(items, batch, mask, ctx)),
            _ => None,
        }
    }

    fn eval_vector_projection(
        &mut self,
        node: &LoweredNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Option<Result<BatchValue>> {
        match node {
            LoweredNode::Field { input, name, data_type } => {
                Some(self.eval_vector_field(input, name, data_type, batch, mask, ctx))
            }
            LoweredNode::Subscript { input, index, base, data_type } => {
                Some(self.eval_vector_subscript(input, index, *base, data_type, batch, mask, ctx))
            }
            LoweredNode::Like { input, pattern, escape, case_insensitive, negated, .. } => Some(
                self.eval_vector_like(input, pattern, *escape, *case_insensitive, *negated, batch, mask, ctx),
            ),
            _ => None,
        }
    }

    fn eval_vector_special(
        &mut self,
        node: &LoweredNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Option<Result<BatchValue>> {
        match node {
            LoweredNode::Selection(sel) => Some(self.eval_vector_selection(sel, batch, mask, ctx)),
            LoweredNode::Drawn { slot, inner } => Some(self.drawn(*slot, inner, EvalInput::Batch(batch), mask, ctx)),
            LoweredNode::TextScore { column, analyzer, args, .. } => {
                Some(self.eval_vector_text_score_node(*column, analyzer, args, batch, mask, ctx))
            }
            _ => None,
        }
    }

    fn eval_vector_text_score_node(
        &mut self,
        column: rtdb_plan::ColumnId,
        analyzer: &'static str,
        args: &[ProgramNode],
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let [document, probe] = args else { return Err(text_score_arity()); };
        let documents = self.eval_vector(document, batch, mask, ctx)?;
        let probes = self.eval_vector(probe, batch, mask, ctx)?;
        self.eval_vector_text_score(column, analyzer, documents, probes, mask.len(), ctx)
    }

    fn eval_vector_op_node(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        match node {
            ProgramNode::Lowered(LoweredNode::Binary { op, kernel, left, right, data_type }) => {
                self.eval_vector_binary(*op, kernel, left, right, data_type, batch, mask, ctx)
            }
            ProgramNode::Lowered(LoweredNode::Unary { op, kernel, input, data_type }) => {
                self.eval_vector_unary(*op, kernel.as_ref(), input, data_type, batch, mask, ctx)
            }
            ProgramNode::Lowered(LoweredNode::Cast { input, plan }) => {
                self.eval_vector_cast(node, input, plan, batch, mask, ctx)
            }
            _ => Err(outside_type("Unhandled lowered vector node")),
        }
    }

    fn eval_vector_node(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if let ProgramNode::Lowered(lowered) = node {
            let result = self.eval_vector_lowered_leaf(lowered, batch, mask, ctx)
                .or_else(|| self.eval_vector_lowered_compound(lowered, batch, mask, ctx))
                .or_else(|| self.eval_vector_projection(lowered, batch, mask, ctx))
                .or_else(|| self.eval_vector_special(lowered, batch, mask, ctx));
            if let Some(result) = result { return result; }
        }
        self.eval_vector_dispatch(node, batch, mask, ctx)
    }

    fn eval_vector_dispatch(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        match node {
            ProgramNode::Lowered(LoweredNode::RunConst { slot, inner, .. })
            | ProgramNode::RowOnly(RowOnlyNode::RunConst { slot, inner, .. }) => {
                self.eval_vector_run_const(*slot, inner, batch, mask, ctx)
            }
            ProgramNode::Lowered(LoweredNode::Call { dispatch, args, result_type })
            | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, result_type }) => {
                self.eval_vector_call(dispatch, args, result_type, batch, mask, ctx)
            }
            _ => self.eval_vector_op_node(node, batch, mask, ctx),
        }
    }

    fn try_read_direct_arrow_vector(
        batch: &ColumnBatch,
        index: usize,
        column: &Column,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<Vector>> {
        let Column::Arrow { array, field, logical } = column else { return Ok(None); };
        let source = logical.clone().map_or_else(|| rtdb_columnar::from_field(field), Ok)?;
        if rtdb_columnar::execution_type(&source) != source { return Ok(None); }
        let logical = Self::direct_type(source, array.logical_null_count());
        let funded = FundedColumn::admit_transport(Arc::clone(array), Arc::clone(batch.column_reservation(index)), None)?;
        let vector = Vector { column: ChargedColumn::from_funded(funded, ctx.budget)?, field: Arc::clone(field), logical };
        Self::masked_vector(vector, mask, ctx).map(Some)
    }

    fn direct_type(source: LogicalType, nulls: usize) -> LogicalType {
        if column_step::read_vector_direct_nullable(source == LogicalType::Nothing, nulls) {
            source.maybe()
        } else {
            source
        }
    }

    fn masked_vector(vector: Vector, mask: &RowMask, ctx: &EvalContext<'_>) -> Result<Vector> {
        match mask {
            RowMask::All(_) => Ok(vector),
            RowMask::One(row) => vector.pick(&[*row], ctx),
            RowMask::Indices(rows) => vector.pick(rows, ctx),
        }
    }

    fn read_vector(
        &self,
        batch: &ColumnBatch,
        index: usize,
        ty: &LogicalType,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Vector> {
        let column = batch.columns.get(index).ok_or_else(column_index_error)?;
        if let Some(direct) = Self::try_read_direct_arrow_vector(batch, index, column, mask, ctx)? {
            return Ok(direct);
        }
        let target = ty.unencoded();
        let field = rtdb_columnar::to_field("value", &target)?;
        let selected;
        let column = match mask {
            RowMask::All(_) => column,
            _ => {
                selected = rtdb_columnar::take_arrow_rows(
                    mask.iter().map(|row| Some((column, batch.column_reservation(index), row))),
                    mask.len(), true, ctx.budget, None,
                )?;
                &selected.0
            }
        };
        Self::layout_column(column, target, &field, mask.len(), ctx)
    }

    fn layout_column(
        column: &Column, target: LogicalType, field: &Field, len: usize, ctx: &EvalContext<'_>,
    ) -> Result<Vector> {
        if let Some((array, scratch)) = rtdb_columnar::relayout_output(column, &target, field, ctx.budget)? {
            let column = FundedColumn::admit_transport(array, scratch, None)?;
            return Vector::new(ChargedColumn::from_funded(column, ctx.budget)?, target);
        }
        Self::read_column_values(column, &target, len, ctx)
    }

    fn read_column_values(column: &Column, target: &LogicalType, len: usize, ctx: &EvalContext<'_>) -> Result<Vector> {
        let mut rows = 0;
        let answer = evaluate_rows(target, len, ctx, |_| { let v = column.value(rows)?; rows += 1; Ok(v) })?;
        let BatchValue::Array(vector) = answer else { return Err(outside_type("Evaluated rows are not an Arrow vector")); };
        Ok(vector)
    }

    fn eval_vector_call(
        &mut self,
        dispatch: &ComputeDispatch,
        args: &[ProgramNode],
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if dispatch.evaluation_policy() != EvaluationPolicy::default() {
            return self.eval_policy_call(dispatch, args, ty, batch, mask, ctx);
        }
        let inputs = KernelInputs::try_map(args, |arg| self.eval_vector(arg, batch, mask, ctx))?;
        self.invoke_kernel(dispatch, inputs.as_slice(), ty, mask.len(), ctx)
    }

    fn invoke_kernel(
        &self,
        dispatch: &ComputeDispatch,
        inputs: &[BatchValue],
        ty: &LogicalType,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        match dispatch {
            ComputeDispatch::Single(handle) => {
                let kernel = self.catalog.compute_overload(*handle)?.kernel;
                if !kernel.is_columnar() {
                    return Self::invoke_rows(inputs, ty, len, ctx, |args| kernel.eval_row(args, ty, ctx));
                }
                let operands = KernelInputs::try_map(inputs, |input| Ok(input.operand()))?;
                let result = kernel.eval_column(operands.as_slice(), len, ty, ctx)?;
                let logical = ty_for_field(result.array(), ty)?;
                Vector::new(result, logical).map(BatchValue::Array)
            }
            ComputeDispatch::PerLeg(legs) => Self::invoke_rows(inputs, ty, len, ctx, |args| {
                let handle = self.catalog.compute_leg(legs, args)?;
                self.catalog.compute_overload(handle)?.kernel.eval_row(args, ty, ctx)
            }),
        }
    }

    fn invoke_rows(
        inputs: &[BatchValue],
        ty: &LogicalType,
        len: usize,
        ctx: &EvalContext<'_>,
        invoke: impl Fn(&[Value]) -> Result<Value>,
    ) -> Result<BatchValue> {
        let mut args = KernelInputs::try_map(inputs, |_| Ok(Value::Null))?;
        let args = args.as_mut_slice();
        evaluate_rows(ty, len, ctx, |row| {
            BatchValue::fill_arguments(inputs, args, row)?;
            invoke(args)
        })
    }

    fn eval_vector_unary_array(
        &mut self,
        op: UnaryOp,
        bound: Option<&BoundOperator<1>>,
        input: BatchValue,
        ty: &LogicalType,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        match op {
            UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown => {
                let _scratch = bitmap_scratch(len, ctx)?;
                let present = input.present(len);
                let bits = if column_step::unary_is_null_inverts(op == UnaryOp::IsNotNull) { !&present } else { present };
                boolean_result(BooleanArray::new(bits, None), ctx)
            }
            UnaryOp::Not => {
                let _scratch = bitmap_scratch(len, ctx)?;
                let input = input.boolean(len, ctx, "NOT requires a boolean operand")?;
                boolean_result(selection::negation(&input), ctx)
            }
            UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::Negate | UnaryOp::BitNot => {
                self.invoke_unary(op, bound, input, ty, len, ctx)
            }
        }
    }

    fn invoke_unary(
        &mut self, op: UnaryOp, bound: Option<&BoundOperator<1>>, input: BatchValue,
        ty: &LogicalType, len: usize, ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let handle = bound.and_then(|b| b.column);
        if let Some(handle) = handle.filter(|_| {
            column_step::unary_supported(op == UnaryOp::BitNot, input.is_polymorphic())
        }) {
            return self.invoke_kernel(&ComputeDispatch::Single(handle), &[input], ty, len, ctx);
        }
        evaluate_rows(ty, len, ctx, |row| self.eval_unary(op, bound, &input.read(row)?, ctx))
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_vector_unary(
        &mut self,
        op: UnaryOp,
        bound: Option<&BoundOperator<1>>,
        node: &ProgramNode,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if let Some(value) = unary_static_predicate(op, node) {
            return Ok(BatchValue::Scalar(Value::Bool(value)));
        }
        if Self::tests_conjunction(op, node) {
            let _scratch = bitmap_scratch(mask.len(), ctx)?;
            return boolean_result(self.passing(node, batch, mask, ctx)?, ctx);
        }
        let input = self.eval_vector(node, batch, mask, ctx)?;
        if let BatchValue::Scalar(value) = input {
            return self.eval_unary(op, bound, &value, ctx).map(BatchValue::Scalar);
        }
        self.eval_vector_unary_array(op, bound, input, ty, mask.len(), ctx)
    }

    fn tests_conjunction(op: UnaryOp, node: &ProgramNode) -> bool {
        op == UnaryOp::IsTrue && conjuncts(node).is_some()
    }

    fn eval_binary_operands(
        &mut self,
        op: BinaryOp,
        predicate: bool,
        left: &ProgramNode,
        right: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<(BatchValue, BatchValue)> {
        let len = mask.len();
        if predicate && asks_right_first(left, right) {
            let right = self.eval_vector(right, batch, mask, ctx)?;
            let left = self.eval_demanded(left, batch, mask, &right.present(len), ctx)?;
            return Ok((left, right));
        }
        let left = self.eval_vector(left, batch, mask, ctx)?;
        let right = if op == BinaryOp::Concat {
            self.eval_demanded(right, batch, mask, &left.present(len), ctx)?
        } else {
            self.eval_vector(right, batch, mask, ctx)?
        };
        Ok((left, right))
    }

    fn eval_predicate_arrow(
        relation: Relation,
        left: &BatchValue,
        right: &BatchValue,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<BatchValue>> {
        let lhs = left.physical_type()?;
        if lhs == DataType::Null {
            return Ok(Some(BatchValue::Scalar(Value::Null)));
        }
        let rhs = right.physical_type()?;
        let same_type = lhs == rhs;
        let comparable = same_type && arrow_comparable(left, right);
        match column_step::predicate_plan(rhs == DataType::Null, same_type, comparable) {
            PredicatePlan::Null => Ok(Some(BatchValue::Scalar(Value::Null))),
            PredicatePlan::Fallback => Ok(None),
            PredicatePlan::Compare => compare_physical(relation, &lhs, left, right, len, ctx),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_vector_binary(
        &mut self,
        op: BinaryOp,
        bound: &BoundOperator<2>,
        left: &ProgramNode,
        right: &ProgramNode,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if self.binary_is_literal_null(op, left, right) { return Ok(BatchValue::Scalar(Value::Null)); }
        if op == BinaryOp::Concat && let Some(result) = text::concat_text_inputs(left, right, batch, mask, ctx)? {
            return Ok(result);
        }
        self.eval_binary_page(op, bound, left, right, ty, batch, mask, ctx)
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_binary_page(
        &mut self,
        op: BinaryOp,
        bound: &BoundOperator<2>,
        left: &ProgramNode,
        right: &ProgramNode,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let relation = op.relation();
        let predicate = relation.is_some();
        let len = mask.len();
        let _scratch = bitmap_scratch(len, ctx)?;
        let (left, right) = match self.eval_binary_operands(op, predicate, left, right, batch, mask, ctx)? {
            (BatchValue::Scalar(l), BatchValue::Scalar(r)) => {
                return self.eval_binary(bound, &[l, r], ctx).map(BatchValue::Scalar);
            }
            inputs => inputs,
        };
        let fast = match relation {
            Some(relation) => Self::eval_predicate_arrow(relation, &left, &right, len, ctx)?,
            None => numeric_binary(op, &left, &right, len, ctx)?,
        };
        if let Some(fast) = fast { return Ok(fast); }
        self.invoke_binary(bound, predicate, left, right, ty, len, ctx)
    }

    #[allow(clippy::too_many_arguments)]
    fn invoke_binary(
        &mut self, bound: &BoundOperator<2>, predicate: bool, left: BatchValue,
        right: BatchValue, ty: &LogicalType, len: usize, ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let col_ok = column_step::binary_column_kernel_eligible(
            predicate, bound.column.is_some(), left.is_polymorphic(), right.is_polymorphic(),
        );
        if col_ok && let Some(handle) = bound.column {
            return self.invoke_kernel(&ComputeDispatch::Single(handle), &[left, right], ty, len, ctx);
        }
        let inputs = [left, right];
        let mut args = [Value::Null, Value::Null];
        evaluate_rows(ty, len, ctx, |row| {
            BatchValue::fill_arguments(&inputs, &mut args, row)?;
            self.eval_binary(bound, &args, ctx)
        })
    }

    fn eval_demanded(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        demand: &arrow_buffer::BooleanBuffer,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if column_step::demand_covers_all_rows(demand.count_set_bits(), mask.len()) {
            return self.eval_vector(node, batch, mask, ctx);
        }
        let selected = filtered_mask(mask, demand, ctx)?;
        let value = self.eval_vector(node, batch, &selected, ctx)?;
        if selected.is_empty() {
            return Ok(value);
        }
        merge_vectors(
            mask.len(),
            node.data_type(),
            vec![SelectedPiece::new(demand, value, ctx)?],
            ctx,
        )
    }
}

fn output_type<'a>(node: &'a ProgramNode, ctx: &EvalContext<'_>) -> Cow<'a, LogicalType> {
    if let ProgramNode::Lowered(LoweredNode::Cast { plan, .. }) = node
        && plan.target.reads_session_zone()
    {
        return Cow::Owned(plan
            .target
            .bind_timezone(&ctx.timezone.to_string())
            .result_type(&plan.source));
    }
    Cow::Borrowed(node.data_type())
}

fn build_values(ty: &LogicalType, values: &[Value], ctx: &EvalContext<'_>) -> Result<Vector> {
    let ty = normalize_output_type(ty, values);
    let funded = rtdb_columnar::build_funded_column(&ty, values, ctx.budget)?;
    Vector::new(ChargedColumn::from_funded(funded, ctx.budget)?, ty)
}

fn evaluate_boolean_rows(
    len: usize,
    ctx: &EvalContext<'_>,
    mut evaluate: impl FnMut(usize) -> Result<Option<bool>>,
) -> Result<BatchValue> {
    use rtdb_columnar::{FundedBooleanBuilder, FundedColumnBuilder};
    let credit = rtdb_budget::credit::Credit::new(ctx.budget);
    let mut output = FundedBooleanBuilder::with_capacity(&credit, len)?;
    for row in 0..len {
        if column_step::read_vector_cancel_due(row) {
            ctx.check_cancelled()?;
        }
        output.append_option(evaluate(row)?)?;
    }
    let output = output.finish()?;
    credit.flush_unused();
    let ty = LogicalType::Scalar(ScalarType::Bool);
    let ty = if column_step::field_is_nullable(output.array().null_count()) {
        ty.maybe()
    } else {
        ty
    };
    Vector::new(ChargedColumn::from_funded(output, ctx.budget)?, ty).map(BatchValue::Array)
}

fn finish_chunked_vectors(
    ty: &LogicalType,
    chunks: Vec<Vector>,
    logical: LogicalType,
    ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let mut chunks = chunks.into_iter();
    let Some(first) = chunks.next() else {
        return build_values(ty, &[], ctx).map(BatchValue::Array);
    };
    if chunks.len() == 0 {
        return first.conform(logical, ctx).map(BatchValue::Array);
    }
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    let columns = std::iter::once(first).chain(chunks)
        .map(|chunk| chunk.into_layout(&field, ctx))
        .collect::<Result<Vec<_>>>()?;
    let arrays = columns.iter().map(|column| column.array().as_ref()).collect::<Vec<_>>();
    let funded = kernel::concat_from_arrays(&arrays, ctx.budget)?;
    let column = ChargedColumn::from_funded(funded, ctx.budget)?;
    Ok(BatchValue::Array(Vector { column, field, logical }))
}

/// Temporary cells are needed only where the scalar ABI returns nested or varying types.
fn evaluate_chunked(
    ty: &LogicalType,
    start: usize,
    len: usize,
    ctx: &EvalContext<'_>,
    mut evaluate: impl FnMut(usize) -> Result<Value>,
    mut chunks: Vec<Vector>,
    mut first: Option<Value>,
) -> Result<BatchValue> {
    const CHUNK: usize = 128;
    let remaining = len - start;
    let scratch = column_step::chunked_scratch_bytes(remaining, size_of::<Value>(), size_of::<Vector>())
        .ok_or_else(column_index_error)?;
    let _scratch = ctx.budget.reserve(scratch)?;
    chunks.reserve(remaining.div_ceil(CHUNK));
    let mut cells = Vec::with_capacity(CHUNK.min(remaining));
    let mut logical = chunks.iter().fold(ty.clone(), |ty, chunk| ty.join(&chunk.logical));
    for chunk_start in (start..len).step_by(CHUNK) {
        ctx.check_cancelled()?;
        for row in chunk_start..column_step::chunk_end_offset(chunk_start, len) {
            cells.push(match first.take() { Some(v) => v, None => evaluate(row)? });
        }
        let chunk = build_values(ty, &cells, ctx)?;
        logical = logical.join(&chunk.logical);
        cells.clear();
        chunks.push(chunk);
    }
    finish_chunked_vectors(ty, chunks, logical, ctx)
}

fn read_boolean_vector(
    vector: &Vector,
    len: usize,
    ctx: &EvalContext<'_>,
    message: &'static str,
) -> Result<BooleanArray> {
    let array = vector.column.array();
    if let Some(array) = array.as_any().downcast_ref::<BooleanArray>() { return Ok(array.clone()); }
    if array.data_type() == &DataType::Null { return Ok(BooleanArray::new_null(len)); }
    collect_booleans(vector, len, ctx, message)
}

fn collect_booleans(vector: &Vector, len: usize, ctx: &EvalContext<'_>, message: &'static str) -> Result<BooleanArray> {
    let mut out = arrow_array::builder::BooleanBuilder::with_capacity(len);
    for i in 0..len {
        if column_step::read_vector_cancel_due(i) { ctx.check_cancelled()?; }
        out.append_option(boolean_cell(&vector.read(i)?, message)?);
    }
    Ok(out.finish())
}

fn boolean_cell(value: &Value, message: &'static str) -> Result<Option<bool>> {
    let bit = match value { Value::Bool(bit) => Some(*bit), _ => None };
    if column_step::boolean_admitted(bit.is_some(), is_null(value)) {
        Ok(bit)
    } else {
        Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, message))
    }
}

impl BatchValue {
    fn boolean(&self, len: usize, ctx: &EvalContext<'_>, message: &'static str) -> Result<BooleanArray> {
        match self {
            Self::Scalar(value) => match boolean_cell(value, message)? {
                Some(true) => Ok(BooleanArray::new(arrow_buffer::BooleanBuffer::new_set(len), None)),
                Some(false) => Ok(BooleanArray::new(arrow_buffer::BooleanBuffer::new_unset(len), None)),
                None => Ok(BooleanArray::new_null(len)),
            },
            Self::Array(vector) => read_boolean_vector(vector, len, ctx, message),
        }
    }

    fn datum(&self, memory: &Arc<MemoryBudget>) -> Result<KernelDatum<'_>> {
        match self {
            Self::Scalar(value) => rtdb_columnar::build_funded_column(
                &value.logical_type(), std::slice::from_ref(value), memory,
            ).map(KernelDatum::Scalar),
            Self::Array(vector) => Ok(KernelDatum::Column(vector.column.array().as_ref())),
        }
    }

    fn is_polymorphic(&self) -> bool {
        let Self::Array(vector) = self else { return false; };
        let outer = vector.outer_value_type();
        matches!(outer, LogicalType::Union(_))
            && outer.legs().iter().filter(|ty| **ty != LogicalType::Null).nth(1).is_some()
    }

    fn monomorphic_scalar(&self) -> Option<ScalarType> {
        let logical = match self {
            Self::Scalar(Value::List(_) | Value::FixedSizeList(_) | Value::Struct(_)
                | Value::Set(_) | Value::Map { .. } | Value::TimestampTzRange(_)) => return None,
            Self::Scalar(value) => value.logical_type(),
            Self::Array(vector) => match vector.outer_value_type() {
                LogicalType::Scalar(scalar) => return Some(scalar.clone()),
                LogicalType::Union(_) => vector.logical.unencoded(),
                _ => return None,
            },
        };
        let logical = match logical { LogicalType::Maybe(inner) => *inner, ty => ty };
        match logical {
            LogicalType::Scalar(scalar) => Some(scalar),
            _ => None,
        }
    }

    fn physical_type(&self) -> Result<DataType> {
        match self {
            Self::Scalar(value) => Ok(rtdb_columnar::to_field("", &value.logical_type())?
                .data_type()
                .clone()),
            Self::Array(vector) => Ok(vector.column.array().data_type().clone()),
        }
    }
}

fn boolean_result(array: BooleanArray, ctx: &EvalContext<'_>) -> Result<BatchValue> {
    Vector::from_arrow(Arc::new(array), ctx).map(BatchValue::Array)
}

fn bitmap_scratch(len: usize, ctx: &EvalContext<'_>) -> Result<Arc<MemoryReservation>> {
    let bytes = column_step::bitmap_scratch_bytes(len).ok_or_else(column_index_error)?;
    ctx.budget.reserve(bytes)
}

fn arrow_comparable(left: &BatchValue, right: &BatchValue) -> bool {
    let lhs = left.monomorphic_scalar();
    lhs == right.monomorphic_scalar()
        && matches!(
            lhs,
            Some(
                ScalarType::I8
                    | ScalarType::I16
                    | ScalarType::I32
                    | ScalarType::I64
                    | ScalarType::Utf8
                    | ScalarType::Bool
                    | ScalarType::F64
                    | ScalarType::DateDay
                    | ScalarType::DateMilli
                    | ScalarType::Timestamp { .. }
            )
        )
}

fn compare_arrow_relation(relation: Relation, left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray> {
    use arrow_ord::cmp;
    let out = match relation {
        Relation::Eq => cmp::eq(left, right),
        Relation::NotEq => cmp::neq(left, right),
        Relation::Lt | Relation::LtEq => ordered_arrow(left, right, false, relation == Relation::LtEq),
        Relation::Gt | Relation::GtEq => ordered_arrow(left, right, true, relation == Relation::GtEq),
    };
    out.map_err(rtdb_columnar::arrow_error)
}

fn ordered_arrow(
    left: &dyn Datum, right: &dyn Datum, greater: bool, inclusive: bool,
) -> std::result::Result<BooleanArray, arrow_schema::ArrowError> {
    use arrow_ord::cmp;
    match (greater, inclusive) {
        (false, false) => cmp::lt(left, right),
        (false, true) => cmp::lt_eq(left, right),
        (true, false) => cmp::gt(left, right),
        (true, true) => cmp::gt_eq(left, right),
    }
}

fn compare_arrow(
    op: BinaryOp,
    left: &BatchValue,
    right: &BatchValue,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<Option<BatchValue>> {
    if scalar_pair(left, right) || !arrow_comparable(left, right) {
        return Ok(None);
    }
    let lhs = left.physical_type()?;
    if lhs != right.physical_type()? { return Ok(None); }
    let Some(relation) = op.relation() else { return Ok(None) };
    compare_physical(relation, &lhs, left, right, len, ctx)
}

fn compare_physical(
    relation: Relation,
    layout: &DataType,
    left: &BatchValue,
    right: &BatchValue,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<Option<BatchValue>> {
    if matches!(layout, DataType::Float64 | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) {
        let result = rtdb_lang::functions::comparison::try_compare_arrow(relation, left.operand(), right.operand(), len, ctx)?;
        let logical = LogicalType::Scalar(ScalarType::Bool).maybe();
        return result.map(|result| Vector::new(result, logical).map(BatchValue::Array)).transpose();
    }
    compare_datums(relation, left, right, len, ctx).map(Some)
}

fn compare_datums(
    relation: Relation,
    left: &BatchValue,
    right: &BatchValue,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let (left, right) = (left.datum(ctx.budget)?, right.datum(ctx.budget)?);
    let _scratch = bitmap_scratch(len, ctx)?;
    boolean_result(compare_arrow_relation(relation, &left, &right)?, ctx)
}

type NumericKernel = fn(&dyn Datum, &dyn Datum) -> std::result::Result<ArrayRef, arrow_schema::ArrowError>;

fn numeric_binary_op(op: BinaryOp) -> Option<NumericKernel> {
    match op {
        BinaryOp::Add => Some(arrow_arith::numeric::add),
        BinaryOp::Subtract => Some(arrow_arith::numeric::sub),
        BinaryOp::Multiply => Some(arrow_arith::numeric::mul),
        _ => None,
    }
}

fn map_numeric_arrow_error(error: arrow_schema::ArrowError) -> Anomaly {
    match error {
        arrow_schema::ArrowError::ArithmeticOverflow(_) => Anomaly::from_code(
            rtdb_value::errors::OVERFLOW_ERROR,
            "data exception - overflow error",
        ),
        _ => rtdb_columnar::arrow_error(error),
    }
}

fn numeric_binary(
    op: BinaryOp,
    left: &BatchValue,
    right: &BatchValue,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<Option<BatchValue>> {
    let Some(operation) = numeric_binary_op(op) else { return Ok(None); };
    let Some(float) = numeric_inputs(left, right) else { return Ok(None); };
    if left.physical_type()? != right.physical_type()? { return Ok(None); }
    run_numeric(operation, left, right, len, ctx, float).map(Some)
}

fn numeric_inputs(left: &BatchValue, right: &BatchValue) -> Option<bool> {
    if scalar_pair(left, right) { return None; }
    let scalar = left.monomorphic_scalar();
    let float = matches!(scalar, Some(ScalarType::F64));
    column_step::numeric_pair(
        scalar == right.monomorphic_scalar(),
        matches!(scalar, Some(ScalarType::I64)),
        float,
    ).then_some(float)
}

fn scalar_pair(left: &BatchValue, right: &BatchValue) -> bool {
    matches!((left, right), (BatchValue::Scalar(_), BatchValue::Scalar(_)))
}

fn run_numeric(
    operation: NumericKernel,
    left: &BatchValue,
    right: &BatchValue,
    len: usize,
    ctx: &EvalContext<'_>,
    float: bool,
) -> Result<BatchValue> {
    // Arrow computes a float for each row, also under a null, and that value is cleared in a second column.
    let bytes = column_step::numeric_binary_scratch_bytes(len, float)
        .ok_or_else(column_index_error)?;
    let _scratch = ctx.budget.reserve(bytes)?;
    let (left, right) = (left.datum(ctx.budget)?, right.datum(ctx.budget)?);
    let result = operation(&left, &right).map_err(map_numeric_arrow_error)?;
    ctx.check_cancelled()?;
    let result = rtdb_columnar::column_rows_only(result)?;
    Vector::from_arrow(result, ctx).map(BatchValue::Array)
}

fn preserves_decimal(logical: &LogicalType, target: &CastTarget) -> bool {
    let source = logical.unencoded();
    let source = match &source { LogicalType::Maybe(value) => value.as_ref(), source => source };
    let LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) = source else { return false; };
    decimal_target(target, *precision, *scale, *bit_width)
}

fn decimal_target(target: &CastTarget, precision: i32, scale: i32, bit_width: u16) -> bool {
    match target {
        CastTarget::DecimalDefault => column_step::decimal_cast_preserved(true, precision, scale, bit_width, 0, 0, 0),
        CastTarget::Decimal { precision: p, scale: s, bit_width: w, .. } => {
            column_step::decimal_cast_preserved(false, precision, scale, bit_width, *p, *s, *w)
        }
        CastTarget::Logical(LogicalType::Scalar(ScalarType::Decimal { precision: p, scale: s, bit_width: w })) => {
            column_step::decimal_cast_preserved(false, precision, scale, bit_width, *p, *s, *w)
        }
        _ => false,
    }
}

fn widen_target_tag(target: &CastTarget) -> Option<WidenTargetTag> {
    let logical = match target {
        CastTarget::Logical(target) => target.clone(),
        CastTarget::SqlInteger(integer) => LogicalType::Scalar(integer.scalar_type()),
        CastTarget::SqlText => LogicalType::Scalar(ScalarType::Utf8),
        _ => return None,
    };
    Some(widen_scalar_tag(logical))
}

fn widen_scalar_tag(logical: LogicalType) -> WidenTargetTag {
    match logical {
        LogicalType::Scalar(ScalarType::I32) => WidenTargetTag::I32,
        LogicalType::Scalar(ScalarType::I64) => WidenTargetTag::I64,
        LogicalType::Scalar(ScalarType::F64) => WidenTargetTag::F64,
        LogicalType::Scalar(ScalarType::Utf8) => WidenTargetTag::Utf8,
        _ => WidenTargetTag::Other,
    }
}

fn widen_source_tag(dt: &DataType) -> WidenSourceTag {
    match dt {
        DataType::Int8 => WidenSourceTag::Int8,
        DataType::Int16 => WidenSourceTag::Int16,
        DataType::Int32 => WidenSourceTag::Int32,
        DataType::Int64 => WidenSourceTag::Int64,
        other => widen_non_integer(other),
    }
}

fn widen_non_integer(dt: &DataType) -> WidenSourceTag {
    match dt {
        DataType::Float32 => WidenSourceTag::Float32,
        DataType::Float64 => WidenSourceTag::Float64,
        DataType::Utf8 => WidenSourceTag::Utf8,
        _ => WidenSourceTag::Other,
    }
}

fn cast_widening_eligible(input: &Vector, plan: &CastPlan) -> Result<bool> {
    let source_ty = input.logical.unencoded();
    if !matches!(source_ty, LogicalType::Scalar(_) | LogicalType::Maybe(_)) { return Ok(false); }
    let field = rtdb_columnar::to_field("value", &source_ty)?;
    if !column_step::plain_metadata(field.metadata() == input.field.metadata(), input.field.metadata().is_empty()) {
        return Ok(false);
    }
    let Some(target) = widen_target_tag(&plan.target) else { return Ok(false); };
    Ok(column_step::cast_widening_safe(target, widen_source_tag(input.column.array().data_type())))
}

fn cast_widening(
    input: &BatchValue,
    plan: &CastPlan,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
) -> Result<Option<Vector>> {
    let BatchValue::Array(input) = input else { return Ok(None); };
    if !cast_widening_eligible(input, plan)? { return Ok(None); }
    widen_array(input, ty, ctx).map(Some)
}

fn widen_array(input: &Vector, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<Vector> {
    let source = input.column.array();
    let ty = if column_step::field_is_nullable(source.logical_null_count()) { ty.clone().maybe() } else { ty.clone() };
    let field = rtdb_columnar::to_field("value", &ty)?;
    if source.data_type() == field.data_type() {
        return Vector::new(input.column.clone(), ty);
    }
    let bytes = column_step::cast_widening_scratch_bytes(source.len()).ok_or_else(column_index_error)?;
    let _scratch = ctx.budget.reserve(bytes)?;
    let result = arrow_cast::cast(source.as_ref(), field.data_type()).map_err(rtdb_columnar::arrow_error)?;
    Vector::new(ChargedColumn::built(result, ctx.budget)?, ty)
}

#[cfg(test)]
#[test]
fn chunk_layout_widens_once_across_empty_null_and_integer_outputs() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let effects = DeterministicEffects::new(Seed(35), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 22);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = crate::tests::test_ctx(&effects, &budget, &scope, &[]);
    let literal = ProgramNode::Lowered(LoweredNode::Literal { value: Value::Null, data_type: LogicalType::Null });
    assert!(std::ptr::eq(output_type(&literal, &ctx).as_ref(), literal.data_type()));
    let baseline = budget.used_bytes();
    let cell = |row: usize| if (128..256).contains(&row) { Value::I64(row as i64) } else { Value::Null };
    for len in [0, 1, 128, 129, 257] {
        let result = evaluate_chunked(&LogicalType::Nothing, 0, len, &ctx, |row| Ok(cell(row)), vec![], None).unwrap();
        let BatchValue::Array(vector) = result else { panic!() };
        let ty = if len <= 128 { LogicalType::Null } else { LogicalType::Scalar(ScalarType::I64).maybe() };
        assert_eq!(vector.column.array().len(), len);
        assert_eq!(vector.logical, ty);
        assert_eq!(vector.field.as_ref(), &rtdb_columnar::to_field("value", &ty).unwrap());
        for row in 0..len {
            assert_eq!(vector.read(row).unwrap(), cell(row));
        }
        drop(vector);
        assert_eq!(budget.used_bytes(), baseline);
    }
}

#[cfg(test)]
#[test]
fn outer_type_probes_agree_with_normalized_legs_without_descending_into_containers() {
    use rtdb_storage_encoding::logical::RunEndWidth;

    let integer = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let union = LogicalType::from_legs([integer.clone(), text.clone(), LogicalType::Null]);
    let record = LogicalType::Struct([("items".to_owned(), LogicalType::list(union.clone()))].into());
    for logical in [
        LogicalType::Nothing, LogicalType::Null, text, integer.clone().maybe(),
        integer.maybe().run_end_encoded(RunEndWidth::I16).unwrap(),
        union.clone(), union.clone().run_end_encoded(RunEndWidth::I32).unwrap(),
        LogicalType::list(union), record.maybe(),
    ] {
        let field = rtdb_columnar::to_field("value", &logical).unwrap();
        let column = ChargedColumn::shared(arrow_array::new_empty_array(field.data_type()));
        let polymorphic = logical.legs().iter().filter(|ty| **ty != LogicalType::Null).count() > 1;
        let normalized = match logical.unencoded() { LogicalType::Maybe(value) => *value, ty => ty };
        let scalar = match normalized { LogicalType::Scalar(ty) => Some(ty), _ => None };
        let value = BatchValue::Array(Vector::new(column, logical).unwrap());
        assert_eq!(value.is_polymorphic(), polymorphic);
        assert_eq!(value.monomorphic_scalar(), scalar);
    }
    for value in [
        Value::I64(4), Value::Null, Value::Undefined, Value::Utf8("sample".into()),
        Value::Struct([("n".into(), Value::I64(2))].into()), Value::list(vec![Value::I64(1), Value::Null]),
    ] {
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("value", &logical).unwrap();
        let scalar = match logical { LogicalType::Scalar(ty) => Some(ty), _ => None };
        let value = BatchValue::Scalar(value);
        assert!(!value.is_polymorphic());
        assert_eq!(value.monomorphic_scalar(), scalar);
        assert_eq!(&value.physical_type().unwrap(), field.data_type());
    }
}

#[cfg(test)]
#[test]
fn arrow_datums_borrow_column_storage_and_broadcast_one_funded_cell_on_either_side() {
    use arrow_array::Int64Array;

    let budget = MemoryBudget::new(1 << 20);
    let array = Int64Array::from(vec![Some(7), None, Some(2)]);
    let start = array.values().as_ptr();
    let vector = Vector::new(ChargedColumn::shared(Arc::new(array)), LogicalType::Scalar(ScalarType::I64).maybe()).unwrap();
    let values = BatchValue::Array(vector);
    let fixed = BatchValue::Scalar(Value::I64(4));
    let column = values.datum(&budget).unwrap();
    let (data, scalar) = column.get();
    assert!(!scalar);
    assert_eq!(data.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ptr(), start);
    assert_eq!(budget.used_bytes(), 0);
    let constant = fixed.datum(&budget).unwrap();
    assert!(constant.get().1);
    assert_eq!(constant.get().0.len(), 1);
    assert!(budget.used_bytes() > 0);
    for (left, right, first, last) in [(&column, &constant, 3i64, -2i64), (&constant, &column, -3, 2)] {
        let less = compare_arrow_relation(Relation::Lt, left, right).unwrap();
        assert_eq!(less.iter().collect::<Vec<_>>(), [Some(first < 0), None, Some(last < 0)]);
        let difference = arrow_arith::numeric::sub(left, right).unwrap();
        let difference = difference.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(difference.iter().collect::<Vec<_>>(), [Some(first), None, Some(last)]);
    }
    drop(constant);
    assert_eq!(budget.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn kernel_inputs_keep_small_calls_inline_and_stop_at_the_first_error() {
    let args = ["a".repeat(512), "b".to_owned(), "c".to_owned()];
    for len in 0..=args.len() {
        let mut inputs = KernelInputs::try_map(&args[..len], |arg| Ok(arg.as_str())).unwrap();
        assert!(match len {
            1 => matches!(inputs, KernelInputs::Unary(_)),
            2 => matches!(inputs, KernelInputs::Binary(_)),
            _ => matches!(inputs, KernelInputs::Variadic(_)),
        });
        assert_eq!(inputs.as_slice().len(), len);
        for (value, input) in inputs.as_slice().iter().zip(&args) {
            assert!(std::ptr::eq(*value, input.as_str()));
        }
        inputs.as_mut_slice().reverse();
        assert!(inputs.as_slice().iter().copied().eq(args[..len].iter().rev().map(String::as_str)));
    }
    for len in [2, 3] {
        let mut read = 0;
        let result = KernelInputs::try_map(&args[..len], |arg| {
            read += 1;
            if arg == "b" { Err(row_missing()) } else { Ok(arg.len()) }
        });
        assert!(result.is_err());
        assert_eq!(read, 2);
    }
}

#[cfg(test)]
#[test]
fn row_kernel_slices_keep_arity_and_refresh_dynamic_inputs() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let effects = DeterministicEffects::new(Seed(38), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = crate::tests::test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::I64);
    let numbers = ChargedColumn::shared(Arc::new(arrow_array::Int64Array::from(vec![2, 5])));
    let inputs = [
        BatchValue::Array(Vector::new(numbers, ty.clone()).unwrap()),
        BatchValue::Scalar(Value::I64(10)), BatchValue::Scalar(Value::I64(100)),
    ];
    for (len, expected) in [(0, [0, 0]), (1, [2, 5]), (2, [12, 15]), (3, [112, 115])] {
        let output = ProgramRun::invoke_rows(&inputs[..len], &ty, 2, &ctx, |values| {
            assert_eq!(values.len(), len);
            let sum = values.iter().map(|value| match value { Value::I64(n) => *n, _ => panic!() }).sum();
            Ok(Value::I64(sum))
        }).unwrap();
        for (row, n) in expected.into_iter().enumerate() {
            assert_eq!(output.read(row).unwrap(), Value::I64(n));
        }
    }
}

#[cfg(test)]
#[test]
fn row_kernel_arguments_refresh_columns_and_keep_broadcast_storage() {
    let column = ChargedColumn::shared(Arc::new(arrow_array::Int64Array::from(vec![Some(3), None, Some(9)])));
    let vector = Vector::new(column, LogicalType::Scalar(ScalarType::I64).maybe()).unwrap();
    let inputs = [BatchValue::Scalar(Value::Utf8("payload".repeat(64))), BatchValue::Array(vector)];
    let mut args = [Value::Null, Value::Null];
    let mut storage = None;
    for (row, expected) in [Value::I64(3), Value::Null, Value::I64(9)].into_iter().enumerate() {
        BatchValue::fill_arguments(&inputs, &mut args, row).unwrap();
        let [Value::Utf8(text), cell] = &args else { panic!("broadcast text is missing"); };
        assert_eq!(*storage.get_or_insert(text.as_ptr()), text.as_ptr());
        assert_eq!(cell, &expected);
    }
}
