//! Arrow execution for a page of active rows. Scalars remain broadcast operands until materialised.

use arrow_array::{Array, ArrayRef, BooleanArray, Datum, Scalar, UInt32Array};
use arrow_schema::{DataType, Field};
use rtdb_columnar::{ChargedColumn, FundedColumn, kernel};
use rtdb_lang::{CastPlan, CastTarget, Operand, kernel::EvaluationPolicy};

use super::*;

mod calls;
mod drawn;
mod nested;
mod scalars;
mod selection;
mod text;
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

impl Vector {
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
            array.logical_null_count() != 0,
        );
        let logical = rtdb_columnar::from_field(&field)?;
        Self::new(ChargedColumn::built(array, ctx.budget)?, logical)
    }

    fn conform(self, target: &LogicalType, ctx: &EvalContext<'_>) -> Result<Self> {
        let field = Arc::new(rtdb_columnar::to_field("value", target)?);
        if self.column.array().data_type() == field.data_type() {
            return Ok(Self {
                column: self.column,
                field,
                logical: target.clone(),
            });
        }
        let array = self.column.into_array();
        let bound = rtdb_columnar::arrow_relayout_bound(array.as_ref(), &self.field, &field)?;
        let scratch = ctx.budget.reserve(bound)?;
        let (_, array) = rtdb_columnar::relayout_arrow_column(array, &self.field, &field)?;
        drop(scratch);
        Self::new(ChargedColumn::built(array, ctx.budget)?, target.clone())
    }

    fn read(&self, row: usize) -> Result<Value> {
        rtdb_columnar::read_value_as(
            &self.logical,
            &self.field,
            self.column.array().as_ref(),
            row,
        )
    }

    fn pick(&self, positions: &[usize], ctx: &EvalContext<'_>) -> Result<Self> {
        let array = self.column.array();
        let column = match positions.first().copied() {
            None => self.column.slice(0, 0)?,
            Some(first) if positions.iter().copied().eq(first..first + positions.len()) => {
                self.column.slice(first, positions.len())?
            }
            Some(_) => {
                let _indices = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
                    positions.len(),
                    size_of::<u32>(),
                )?)?;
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
                ChargedColumn::from_funded(funded, ctx.budget)?
            }
        };
        Ok(Self {
            column,
            field: Arc::clone(&self.field),
            logical: self.logical.clone(),
        })
    }
}

impl BatchValue {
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

    fn materialize(
        self,
        declared: &LogicalType,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<Vector> {
        match self {
            Self::Array(vector) => {
                let target = declared.join(&vector.logical);
                vector.conform(&target, ctx)
            }
            Self::Scalar(value) => {
                let ty = if len == 0 {
                    empty_type(declared)
                } else {
                    declared.join(&value.logical_type())
                };
                if len == 0 {
                    return build_values(&ty, &[], ctx);
                }
                let scalar_type = if is_null(&value) {
                    ty.clone()
                } else {
                    value.logical_type()
                };
                let single =
                    rtdb_columnar::build_funded_column(&scalar_type, &[value], ctx.budget)?;
                let single = Vector::new(
                    ChargedColumn::from_funded(single, ctx.budget)?,
                    scalar_type,
                )?;
                if len == 1 {
                    return single.conform(&ty, ctx);
                }
                let _indices = ctx
                    .budget
                    .reserve(rtdb_budget::allocation::checked_mul(len, size_of::<u32>())?)?;
                let array = kernel::take_from_array(
                    single.column.array().as_ref(),
                    &UInt32Array::from(vec![0; len]),
                    ctx.budget,
                )?;
                Vector::new(
                    ChargedColumn::from_funded(array, ctx.budget)?,
                    single.logical,
                )?
                .conform(&ty, ctx)
            }
        }
    }
}

fn ty_for_field(array: &ArrayRef, target: &LogicalType) -> Result<LogicalType> {
    let field = rtdb_columnar::to_field("value", target)?;
    let nullable = array.logical_null_count() != 0;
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
    ) -> Result<(ChargedColumn, LogicalType)> {
        self.open();
        let root = &self.program.root;
        let result_type = output_type(root, ctx);
        let result = self
            .eval_vector(root, batch, &RowMask::All(batch.len), ctx)?
            .materialize(&result_type, batch.len, ctx)?;
        Ok((result.column, result.logical))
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
                if row & 0x3ff == 0 {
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

    fn eval_vector_node(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        match node {
            ProgramNode::Lowered(LoweredNode::Literal { value, .. }) => {
                Ok(BatchValue::Scalar(value.clone()))
            }
            ProgramNode::Lowered(LoweredNode::Column { index, data_type }) => self
                .read_vector(batch, *index, data_type, mask, ctx)
                .map(BatchValue::Array),
            ProgramNode::Lowered(LoweredNode::Parameter { index, .. }) => self
                .parameters
                .parameter_value(*index)
                .map(BatchValue::Scalar),
            ProgramNode::Lowered(LoweredNode::Correlated { depth, id, .. }) => self
                .parameters
                .correlated_value(*depth, *id)?
                .map(BatchValue::Scalar)
                .ok_or_else(|| {
                    Anomaly::from_code(
                        crate::errors::MISSING_CORRELATED_COLUMN,
                        "Correlated row is unavailable",
                    )
                }),
            ProgramNode::Lowered(LoweredNode::RunConst { slot, inner, .. })
            | ProgramNode::RowOnly(RowOnlyNode::RunConst { slot, inner, .. }) => {
                if let Some(value) = self.ready(*slot) {
                    return Ok(BatchValue::Scalar(value.clone()));
                }
                let first = mask.iter().next().ok_or_else(row_missing)?;
                let value = self
                    .eval_vector(inner, batch, &RowMask::One(first), ctx)?
                    .read(0)?;
                self.settle(*slot, value.clone());
                Ok(BatchValue::Scalar(value))
            }
            ProgramNode::Lowered(LoweredNode::Binary {
                op,
                kernel,
                left,
                right,
                data_type,
            }) => self.eval_vector_binary(*op, kernel, left, right, data_type, batch, mask, ctx),
            ProgramNode::Lowered(LoweredNode::Unary {
                op,
                kernel,
                input,
                data_type,
            }) => self.eval_vector_unary(*op, kernel.as_ref(), input, data_type, batch, mask, ctx),
            ProgramNode::Lowered(LoweredNode::Cast { input, plan }) => {
                let input = self.eval_vector(input, batch, mask, ctx)?;
                if let BatchValue::Scalar(value) = input {
                    return plan.apply_value(&value, ctx).map(BatchValue::Scalar);
                }
                let ty = output_type(node, ctx);
                if let BatchValue::Array(vector) = &input
                    && preserves_decimal(&vector.logical, &plan.target)
                {
                    // An identity decimal cast can feed a comparison or a text cast without
                    // rebuilding an aggregate coefficient that exceeds its declared precision.
                    return Ok(input);
                }
                if let Some(array) = cast_widening(&input, plan, &ty, ctx)? {
                    return Ok(BatchValue::Array(array));
                }
                if let Some(array) = plan.try_apply_arrow(input.operand(), mask.len(), ctx)? {
                    let logical = ty_for_field(array.array(), &ty)?;
                    return Vector::new(array, logical).map(BatchValue::Array);
                }
                evaluate_rows(&ty, mask.len(), ctx, |row| {
                    plan.apply_value(&input.read(row)?, ctx)
                })
            }
            ProgramNode::Lowered(LoweredNode::Selection(node)) => {
                self.eval_vector_selection(node, batch, mask, ctx)
            }
            ProgramNode::Lowered(LoweredNode::Call {
                dispatch,
                args,
                result_type,
            })
            | ProgramNode::RowOnly(RowOnlyNode::Call {
                dispatch,
                args,
                result_type,
            }) => self.eval_vector_call(dispatch, args, result_type, batch, mask, ctx),
            ProgramNode::Lowered(LoweredNode::Struct { fields, .. }) => {
                self.eval_vector_struct(fields, batch, mask, ctx)
            }
            ProgramNode::Lowered(LoweredNode::Drawn { slot, inner }) => self.drawn(*slot, inner, EvalInput::Batch(batch), mask, ctx),
            ProgramNode::Lowered(LoweredNode::RowCopy { columns, .. }) => {
                self.eval_vector_row_copy(columns, batch, mask, ctx)
            }
            ProgramNode::Lowered(LoweredNode::List { items, .. }) => {
                self.eval_vector_list(items, batch, mask, ctx)
            }
            ProgramNode::Lowered(LoweredNode::Field {
                input,
                name,
                data_type,
            }) => self.eval_vector_field(input, name, data_type, batch, mask, ctx),
            ProgramNode::Lowered(LoweredNode::TextScore {
                column,
                analyzer,
                args,
                ..
            }) => {
                let [document, probe] = args.as_slice() else {
                    return Err(text_score_arity());
                };
                let documents = self.eval_vector(document, batch, mask, ctx)?;
                let probes = self.eval_vector(probe, batch, mask, ctx)?;
                self.eval_vector_text_score(*column, analyzer, documents, probes, mask.len(), ctx)
            }
            ProgramNode::Lowered(LoweredNode::Like {
                input,
                pattern,
                escape,
                case_insensitive,
                negated,
                ..
            }) => self.eval_vector_like(
                input,
                pattern,
                *escape,
                *case_insensitive,
                *negated,
                batch,
                mask,
                ctx,
            ),
            ProgramNode::Lowered(LoweredNode::Subscript {
                input,
                index,
                base,
                data_type,
            }) => self.eval_vector_subscript(input, index, *base, data_type, batch, mask, ctx),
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
        if let Column::Arrow {
            array,
            field,
            logical,
        } = column
        {
            let source = logical
                .clone()
                .map_or_else(|| rtdb_columnar::from_field(field), Ok)?;
            if rtdb_columnar::execution_type(&source) == source {
                let logical = if source != LogicalType::Nothing && array.logical_null_count() > 0 {
                    source.maybe()
                } else {
                    source
                };
                let funded = FundedColumn::admit_transport(
                    Arc::clone(array),
                    Arc::clone(batch.column_reservation(index)),
                    None,
                )?;
                let vector = Vector {
                    column: ChargedColumn::from_funded(funded, ctx.budget)?,
                    field: Arc::clone(field),
                    logical,
                };
                return match mask {
                    RowMask::All(_) => Ok(vector),
                    RowMask::One(row) => vector.pick(&[*row], ctx),
                    RowMask::Indices(rows) => vector.pick(rows, ctx),
                };
            }
        }
        let target = ty.unencoded();
        let field = rtdb_columnar::to_field("value", &target)?;
        let selected;
        let column = match mask {
            RowMask::All(_) => column,
            _ => {
                selected = rtdb_columnar::take_arrow_rows(
                    mask.iter()
                        .map(|row| Some((column, batch.column_reservation(index), row))),
                    mask.len(),
                    true,
                    ctx.budget,
                    None,
                )?;
                &selected.0
            }
        };
        if let Some((array, scratch)) =
            rtdb_columnar::relayout_output(column, &target, &field, ctx.budget)?
        {
            let column = FundedColumn::admit_transport(array, scratch, None)?;
            return Vector::new(ChargedColumn::from_funded(column, ctx.budget)?, target);
        }
        let mut rows = 0;
        let answer = evaluate_rows(&target, mask.len(), ctx, |_| {
            let value = column.value(rows)?;
            rows += 1;
            Ok(value)
        })?;
        let BatchValue::Array(vector) = answer else {
            return Err(outside_type("Evaluated rows are not an Arrow vector"));
        };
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
        let inputs = args
            .iter()
            .map(|arg| self.eval_vector(arg, batch, mask, ctx))
            .collect::<Result<Vec<_>>>()?;
        self.invoke_kernel(dispatch, &inputs, ty, mask.len(), ctx)
    }

    fn invoke_kernel(
        &self,
        dispatch: &ComputeDispatch,
        inputs: &[BatchValue],
        ty: &LogicalType,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if let ComputeDispatch::Single(handle) = dispatch {
            let kernel = self.catalog.compute_overload(*handle)?.kernel;
            if kernel.is_columnar() {
                let operands = inputs.iter().map(BatchValue::operand).collect::<Vec<_>>();
                let result = kernel.eval_column(&operands, len, ty, ctx)?;
                let logical = ty_for_field(result.array(), ty)?;
                return Vector::new(result, logical).map(BatchValue::Array);
            }
        }
        let mut args = Vec::with_capacity(inputs.len());
        evaluate_rows(ty, len, ctx, |row| {
            args.clear();
            for input in inputs {
                args.push(input.read(row)?);
            }
            let handle = match dispatch {
                ComputeDispatch::Single(handle) => *handle,
                ComputeDispatch::PerLeg(legs) => select_leg_handle(self.catalog, legs, &args)?,
            };
            self.catalog
                .compute_overload(handle)?
                .kernel
                .eval_row(&args, ty, ctx)
        })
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
        if op == UnaryOp::IsTrue && conjuncts(node).is_some() {
            let _scratch = bitmap_scratch(mask.len(), ctx)?;
            return boolean_result(self.passing(node, batch, mask, ctx)?, ctx);
        }
        let input = self.eval_vector(node, batch, mask, ctx)?;
        if let BatchValue::Scalar(value) = input {
            return self.eval_unary(op, bound, &value, ctx).map(BatchValue::Scalar);
        }
        let len = mask.len();
        match (op, bound.and_then(|bound| bound.column)) {
            (UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown, _) => {
                let _scratch = bitmap_scratch(len, ctx)?;
                let present = input.present(len);
                let bits = if op == UnaryOp::IsNotNull {
                    present
                } else {
                    !&present
                };
                boolean_result(BooleanArray::new(bits, None), ctx)
            }
            (UnaryOp::Not, _) => {
                let _scratch = bitmap_scratch(len, ctx)?;
                let input = input.boolean(len, ctx, "NOT requires a boolean operand")?;
                boolean_result(selection::negation(&input), ctx)
            }
            (UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::Negate, Some(handle))
                if !input.is_polymorphic() =>
            {
                self.invoke_kernel(&ComputeDispatch::Single(handle), &[input], ty, len, ctx)
            }
            (UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::Negate | UnaryOp::BitNot, _) => {
                evaluate_rows(ty, len, ctx, |row| {
                    self.eval_unary(op, bound, &input.read(row)?, ctx)
                })
            }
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
        let predicate = op.relation().is_some();
        if self.binary_is_literal_null(op, left, right) {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        if op == BinaryOp::Concat
            && let Some(result) = text::concat_text_inputs(left, right, batch, mask, ctx)?
        {
            return Ok(result);
        }
        let len = mask.len();
        let _scratch = bitmap_scratch(len, ctx)?;
        let (left, right) = if predicate && asks_right_first(left, right) {
            let right = self.eval_vector(right, batch, mask, ctx)?;
            let left = self.eval_demanded(left, batch, mask, &right.present(len), ctx)?;
            (left, right)
        } else {
            let left = self.eval_vector(left, batch, mask, ctx)?;
            let right = if op == BinaryOp::Concat {
                self.eval_demanded(right, batch, mask, &left.present(len), ctx)?
            } else {
                self.eval_vector(right, batch, mask, ctx)?
            };
            (left, right)
        };
        if let (BatchValue::Scalar(left), BatchValue::Scalar(right)) = (&left, &right) {
            return self.eval_binary(bound, left, right, ctx).map(BatchValue::Scalar);
        }
        if predicate {
            if left.physical_type()? == DataType::Null || right.physical_type()? == DataType::Null {
                return Ok(BatchValue::Scalar(Value::Null));
            }
            if let Some(result) = compare_arrow(op, &left, &right, len, ctx)? {
                return Ok(result);
            }
        }
        if let Some(result) = numeric_binary(op, &left, &right, len, ctx)? {
            return Ok(result);
        }
        if !predicate
            && let Some(handle) = bound.column
            && !left.is_polymorphic() && !right.is_polymorphic()
        {
            return self.invoke_kernel(&ComputeDispatch::Single(handle), &[left, right], ty, len, ctx);
        }
        evaluate_rows(ty, len, ctx, |row| {
            self.eval_binary(bound, &left.read(row)?, &right.read(row)?, ctx)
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
        if demand.count_set_bits() == mask.len() {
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

fn output_type(node: &ProgramNode, ctx: &EvalContext<'_>) -> LogicalType {
    if let ProgramNode::Lowered(LoweredNode::Cast { plan, .. }) = node
        && plan.target.reads_session_zone()
    {
        return plan
            .target
            .bind_timezone(&ctx.timezone.to_string())
            .result_type(&plan.source);
    }
    node.data_type().clone()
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
        if row & 0x3ff == 0 {
            ctx.check_cancelled()?;
        }
        output.append_option(evaluate(row)?)?;
    }
    let output = output.finish()?;
    credit.flush_unused();
    let ty = LogicalType::Scalar(ScalarType::Bool);
    let ty = if output.array().null_count() > 0 {
        ty.maybe()
    } else {
        ty
    };
    Vector::new(ChargedColumn::from_funded(output, ctx.budget)?, ty).map(BatchValue::Array)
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
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_add(
        CHUNK.min(remaining) * size_of::<Value>(),
        remaining.div_ceil(CHUNK) * size_of::<Vector>(),
    )?)?;
    chunks.reserve(remaining.div_ceil(CHUNK));
    let mut cells = Vec::with_capacity(CHUNK.min(remaining));
    let mut logical = chunks
        .iter()
        .fold(ty.clone(), |ty, chunk| ty.join(&chunk.logical));
    for start in (start..len).step_by(CHUNK) {
        ctx.check_cancelled()?;
        for row in start..(start + CHUNK).min(len) {
            cells.push(match first.take() {
                Some(value) => value,
                None => evaluate(row)?,
            });
        }
        let chunk = build_values(ty, &cells, ctx)?;
        logical = logical.join(&chunk.logical);
        cells.clear();
        chunks.push(chunk);
    }
    let chunks = chunks
        .into_iter()
        .map(|chunk| chunk.conform(&logical, ctx))
        .collect::<Result<Vec<_>>>()?;
    let mut chunks = chunks.into_iter();
    let Some(first) = chunks.next() else {
        return build_values(ty, &[], ctx).map(BatchValue::Array);
    };
    if chunks.len() == 0 {
        return Ok(BatchValue::Array(first));
    }
    let rest = chunks.collect::<Vec<_>>();
    let arrays = std::iter::once(&first)
        .chain(&rest)
        .map(|vector| vector.column.array().as_ref())
        .collect::<Vec<_>>();
    let funded = kernel::concat_from_arrays(&arrays, ctx.budget)?;
    Vector::new(ChargedColumn::from_funded(funded, ctx.budget)?, logical).map(BatchValue::Array)
}

impl BatchValue {
    fn boolean(
        &self,
        len: usize,
        ctx: &EvalContext<'_>,
        message: &'static str,
    ) -> Result<BooleanArray> {
        let mismatch = || Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, message);
        match self {
            Self::Scalar(Value::Bool(value)) => Ok(BooleanArray::new(
                if *value {
                    arrow_buffer::BooleanBuffer::new_set(len)
                } else {
                    arrow_buffer::BooleanBuffer::new_unset(len)
                },
                None,
            )),
            Self::Scalar(value) if is_null(value) => Ok(BooleanArray::new_null(len)),
            Self::Scalar(_) => Err(mismatch()),
            Self::Array(vector) => {
                let array = vector.column.array();
                if let Some(array) = array.as_any().downcast_ref::<BooleanArray>() {
                    return Ok(array.clone());
                }
                if array.data_type() == &DataType::Null {
                    return Ok(BooleanArray::new_null(len));
                }
                let mut out = arrow_array::builder::BooleanBuilder::with_capacity(len);
                for i in 0..len {
                    if i & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    match vector.read(i)? {
                        Value::Bool(value) => out.append_value(value),
                        value if is_null(&value) => out.append_null(),
                        _ => return Err(mismatch()),
                    }
                }
                Ok(out.finish())
            }
        }
    }

    fn datum(&self, ctx: &EvalContext<'_>) -> Result<Box<dyn Datum + '_>> {
        match self {
            Self::Scalar(value) => {
                let vector = rtdb_columnar::build_funded_column(
                    &value.logical_type(),
                    std::slice::from_ref(value),
                    ctx.budget,
                )?;
                Ok(Box::new(Scalar::new(Arc::clone(vector.array()))))
            }
            Self::Array(vector) => Ok(Box::new(vector.column.array().as_ref())),
        }
    }

    fn is_polymorphic(&self) -> bool {
        matches!(self, Self::Array(vector) if vector.logical.legs().iter().filter(|ty| **ty != LogicalType::Null).count() > 1)
    }

    fn monomorphic_scalar(&self) -> Option<ScalarType> {
        let logical = match self {
            Self::Scalar(value) => value.logical_type(),
            Self::Array(vector) => vector.logical.unencoded(),
        };
        match logical {
            LogicalType::Scalar(scalar) => Some(scalar),
            LogicalType::Maybe(inner) => match *inner {
                LogicalType::Scalar(scalar) => Some(scalar),
                _ => None,
            },
            _ => None,
        }
    }

    fn physical_type(&self) -> Result<DataType> {
        match self {
            Self::Scalar(value) => Ok(rtdb_columnar::to_field("value", &value.logical_type())?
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
    ctx.budget.reserve(rtdb_budget::allocation::checked_add(
        len.div_ceil(8) * 8,
        512,
    )?)
}

fn arrow_comparable(left: &BatchValue, right: &BatchValue) -> Result<bool> {
    let lhs = left.monomorphic_scalar();
    Ok(lhs == right.monomorphic_scalar()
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
        && left.physical_type()? == right.physical_type()?)
}

fn compare_arrow(
    op: BinaryOp,
    left: &BatchValue,
    right: &BatchValue,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<Option<BatchValue>> {
    if matches!((left, right), (BatchValue::Scalar(_), BatchValue::Scalar(_)))
        || !arrow_comparable(left, right)?
    {
        return Ok(None);
    }
    let Some(relation) = op.relation() else { return Ok(None) };
    if matches!(left.physical_type()?, DataType::Float64 | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) {
        let result = rtdb_lang::functions::comparison::try_compare_arrow(
            relation,
            left.operand(),
            right.operand(),
            len,
            ctx,
        )?;
        let logical = LogicalType::Scalar(ScalarType::Bool).maybe();
        return result.map(|result| Vector::new(result, logical).map(BatchValue::Array)).transpose();
    }
    let left = left.datum(ctx)?;
    let right = right.datum(ctx)?;
    use arrow_ord::cmp;
    let compare = match relation {
        Relation::Eq => cmp::eq,
        Relation::NotEq => cmp::neq,
        Relation::Lt => cmp::lt,
        Relation::LtEq => cmp::lt_eq,
        Relation::Gt => cmp::gt,
        Relation::GtEq => cmp::gt_eq,
    };
    let _scratch = bitmap_scratch(len, ctx)?;
    boolean_result(
        compare(left.as_ref(), right.as_ref()).map_err(rtdb_columnar::arrow_error)?,
        ctx,
    ).map(Some)
}

fn numeric_binary(
    op: BinaryOp,
    left: &BatchValue,
    right: &BatchValue,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<Option<BatchValue>> {
    let operation = match op {
        BinaryOp::Add => arrow_arith::numeric::add,
        BinaryOp::Subtract => arrow_arith::numeric::sub,
        BinaryOp::Multiply => arrow_arith::numeric::mul,
        _ => return Ok(None),
    };
    if matches!(
        (left, right),
        (BatchValue::Scalar(_), BatchValue::Scalar(_))
    ) {
        return Ok(None);
    }
    let scalar = left.monomorphic_scalar();
    if scalar != right.monomorphic_scalar()
        || !matches!(scalar, Some(ScalarType::I64 | ScalarType::F64))
        || left.physical_type()? != right.physical_type()?
    {
        return Ok(None);
    }
    // Arrow computes a float for each row, also under a null, and that value is cleared in a second column.
    let floats = scalar == Some(ScalarType::F64);
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_add(
        rtdb_budget::allocation::checked_mul(len, if floats { 18 } else { 9 })?,
        512,
    )?)?;
    let left = left.datum(ctx)?;
    let right = right.datum(ctx)?;
    let result = operation(left.as_ref(), right.as_ref()).map_err(|error| match error {
        arrow_schema::ArrowError::ArithmeticOverflow(_) => Anomaly::from_code(
            rtdb_value::errors::OVERFLOW_ERROR,
            "data exception - overflow error",
        ),
        _ => rtdb_columnar::arrow_error(error),
    })?;
    ctx.check_cancelled()?;
    let result = rtdb_columnar::column_rows_only(result)?;
    Ok(Some(BatchValue::Array(Vector::from_arrow(result, ctx)?)))
}

fn preserves_decimal(logical: &LogicalType, target: &CastTarget) -> bool {
    let source = logical.unencoded();
    let source = match &source {
        LogicalType::Maybe(value) => value.as_ref(),
        source => source,
    };
    let LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) = source else {
        return false;
    };
    match target {
        CastTarget::DecimalDefault(_) => true,
        CastTarget::Decimal { precision: p, scale: s, bit_width: w, .. } =>
            (precision, scale, bit_width) == (p, s, w),
        CastTarget::Logical(LogicalType::Scalar(target)) =>
            target == &ScalarType::Decimal { precision: *precision, scale: *scale, bit_width: *bit_width },
        _ => false,
    }
}

fn cast_widening(
    input: &BatchValue,
    plan: &CastPlan,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
) -> Result<Option<Vector>> {
    let BatchValue::Array(input) = input else {
        return Ok(None);
    };
    let source = input.column.array();
    let source_ty = input.logical.unencoded();
    if !matches!(source_ty, LogicalType::Scalar(_) | LogicalType::Maybe(_))
        || rtdb_columnar::to_field("value", &source_ty)?.metadata() != input.field.metadata()
        || !input.field.metadata().is_empty()
    {
        return Ok(None);
    }
    let target = match &plan.target {
        CastTarget::Logical(target) => target.clone(),
        CastTarget::SqlInteger(integer) => LogicalType::Scalar(integer.scalar_type()),
        CastTarget::SqlText => LogicalType::Scalar(ScalarType::Utf8),
        _ => return Ok(None),
    };
    let safe = matches!(
        (&target, source.data_type()),
        (
            LogicalType::Scalar(ScalarType::I32),
            DataType::Int8 | DataType::Int16 | DataType::Int32
        ) | (
            LogicalType::Scalar(ScalarType::I64),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        ) | (
            LogicalType::Scalar(ScalarType::F64),
            DataType::Float32 | DataType::Float64
        ) | (LogicalType::Scalar(ScalarType::Utf8), DataType::Utf8)
    );
    if !safe {
        return Ok(None);
    }
    let ty = if source.logical_null_count() > 0 {
        ty.clone().maybe()
    } else {
        ty.clone()
    };
    let field = rtdb_columnar::to_field("value", &ty)?;
    if source.data_type() == field.data_type() {
        return Ok(Some(Vector::new(input.column.clone(), ty)?));
    }
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_add(
        rtdb_budget::allocation::checked_mul(source.len(), 9)?,
        512,
    )?)?;
    let result =
        arrow_cast::cast(source.as_ref(), field.data_type()).map_err(rtdb_columnar::arrow_error)?;
    Vector::new(ChargedColumn::built(result, ctx.budget)?, ty).map(Some)
}
