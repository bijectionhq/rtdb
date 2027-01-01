use super::*;

#[path = "calls_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod calls_step;

pub(in crate::run) fn null_operand<'a>(left: &'a ProgramNode, right: &'a ProgramNode) -> Option<(&'a ProgramNode, bool)> {
    let first = calls_step::null_on_left(is_null_literal(left), is_null_literal(right))?;
    Some((if first { right } else { left }, first))
}

impl ProgramRun<'_> {
    pub(super) fn eval_policy_call(
        &mut self,
        dispatch: &ComputeDispatch,
        args: &[ProgramNode],
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let policy = dispatch.evaluation_policy();
        let _scratch = bitmap_scratch(mask.len(), ctx)?;
        if let Some(early) = self.policy_access(dispatch, args, ty, batch, mask, ctx)? {
            return Ok(early);
        }
        if let Some(end) = evaluated_for_null(policy, args) {
            self.policy_payloads(args, end, batch, mask, ctx)?;
            return Ok(BatchValue::Scalar(Value::Null));
        }
        let inputs = self.policy_inputs(policy.order, args, batch, mask, ctx)?;
        self.invoke_kernel(dispatch, inputs.as_slice(), ty, mask.len(), ctx)
    }

    /// The answer of an operation that looks at its operands before their ordinary evaluation, if this call has one.
    fn policy_access(
        &mut self, dispatch: &ComputeDispatch, args: &[ProgramNode], ty: &LogicalType, batch: &ColumnBatch, mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<BatchValue>> {
        match (dispatch.evaluation_policy().access, args) {
            (OperandAccess::Array(access), _) => self
                .eval_array_call(access, args, EvalInput::Batch(batch), mask, ctx)
                .map(|values| build_values(ty, &values?, ctx).map(BatchValue::Array))
                .transpose(),
            (OperandAccess::RegexPatternFirst, _) => self.eval_vector_regex(args, batch, mask, ctx).map(Some),
            (OperandAccess::ParameterEntityId, _) => self.policy_entity_id(dispatch, args, ty, batch, mask, ctx),
            (access, _) => self.policy_null_access(access, args, ty, batch, mask, ctx),
        }
    }

    fn policy_entity_id(
        &mut self, dispatch: &ComputeDispatch, args: &[ProgramNode], ty: &LogicalType, batch: &ColumnBatch, mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<BatchValue>> {
        let [ProgramNode::Lowered(LoweredNode::Parameter { index, .. })] = args else { return Ok(None); };
        if self.parameters.parameter_arrow_cell(*index).is_none() {
            return Ok(None);
        }
        let values = self.eval_call(dispatch, args, ty, EvalInput::Batch(batch), mask, ctx)?;
        build_values(ty, &values, ctx).map(BatchValue::Array).map(Some)
    }

    fn policy_null_access(
        &mut self, access: OperandAccess, args: &[ProgramNode], ty: &LogicalType, batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Option<BatchValue>> {
        match (access, args) {
            (OperandAccess::NullIf, [left, right]) => self.policy_null_if(left, right, ty, batch, mask, ctx).map(Some),
            (OperandAccess::NullOrdering { first }, [left, right]) => {
                self.policy_null_ordering(first, left, right, batch, mask, ctx)
            }
            _ => Ok(static_null_value(access, args).map(BatchValue::Scalar)),
        }
    }

    fn policy_null_ordering(
        &mut self, first: bool, left: &ProgramNode, right: &ProgramNode, batch: &ColumnBatch, mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<BatchValue>> {
        let Some((other, null_is_left)) = null_operand(left, right) else {
            return Ok(None);
        };
        let sign = run_step::null_ordering_nonnull_sign(null_is_left, first);
        if statically_present(other) {
            return Ok(Some(BatchValue::Scalar(Value::I32(sign))));
        }
        let present = self.eval_vector(other, batch, mask, ctx)?.present(mask.len());
        let signs = arrow_array::Int32Array::from_iter_values(
            present.iter().map(|valid| calls_step::ordering_at(valid, sign)),
        );
        Vector::from_arrow(Arc::new(signs), ctx).map(BatchValue::Array).map(Some)
    }

    fn policy_null_if(
        &mut self, left: &ProgramNode, right: &ProgramNode, ty: &LogicalType, batch: &ColumnBatch, mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let left = self.eval_vector(left, batch, mask, ctx)?;
        let demand = left.present(mask.len());
        let compared = self.compare_candidate(selection::Candidate::Equal, &left, right, batch, mask, &demand, ctx)?;
        let keep = selection::lift_bits(&demand, &!&selection::tested_bits(&compared, Definite::IsTrue))?;
        let count = keep.count_set_bits();
        if count == 0 {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        if column_step::demand_covers_all_rows(count, mask.len()) {
            return Ok(left);
        }
        let picked = SelectedPiece::picked(&keep, left, ctx)?;
        merge_vectors(mask.len(), ty, vec![picked], ctx)
    }

    /// Evaluates the first `end` arguments that select a payload, for the errors that they raise.
    fn policy_payloads(
        &mut self, args: &[ProgramNode], end: usize, batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<()> {
        for arg in args.iter().take(end).filter(|arg| selects_payload(arg)) {
            self.eval_vector(arg, batch, mask, ctx)?;
        }
        Ok(())
    }

    fn policy_inputs(
        &mut self, order: ArgumentOrder, args: &[ProgramNode], batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<KernelInputs<BatchValue>> {
        match (order, args) {
            (ArgumentOrder::FiniteFirst, [input, scale]) => {
                let input = self.eval_vector(input, batch, mask, ctx)?;
                let finite = finite_rows(&input, mask.len(), ctx)?;
                let scale = self.eval_demanded(scale, batch, mask, &finite, ctx)?;
                Ok(KernelInputs::Binary([input, scale]))
            }
            (ArgumentOrder::PresentSecond, [base, input]) => {
                let input = self.eval_vector(input, batch, mask, ctx)?;
                let base = self.eval_demanded(base, batch, mask, &input.present(mask.len()), ctx)?;
                Ok(KernelInputs::Binary([base, input]))
            }
            _ => self.policy_remaining(order, args, batch, mask, ctx),
        }
    }

    fn policy_remaining(
        &mut self, order: ArgumentOrder, args: &[ProgramNode], batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<KernelInputs<BatchValue>> {
        match (order, args) {
            (ArgumentOrder::IntervalOriginSource, [stride, source, origin @ ..]) => {
                self.policy_interval(stride, source, origin.first(), batch, mask, ctx)
            }
            (ArgumentOrder::DeferNonNullCast, [left, right]) => self.policy_deferred_cast(left, right, batch, mask, ctx),
            _ => KernelInputs::try_map(args, |arg| self.eval_vector(arg, batch, mask, ctx)),
        }
    }

    fn policy_interval(
        &mut self, stride: &ProgramNode, source: &ProgramNode, origin: Option<&ProgramNode>, batch: &ColumnBatch,
        mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<KernelInputs<BatchValue>> {
        let stride = self.eval_vector(stride, batch, mask, ctx)?;
        let origin = origin.map(|origin| self.eval_vector(origin, batch, mask, ctx)).transpose()?;
        let mut demand = stride.present(mask.len());
        if let Some(origin) = &origin {
            demand = &demand & &origin.present(mask.len());
        }
        let source = self.eval_demanded(source, batch, mask, &demand, ctx)?;
        Ok(match origin {
            Some(origin) => KernelInputs::Variadic(vec![stride, source, origin]),
            None => KernelInputs::Binary([stride, source]),
        })
    }

    fn policy_deferred_cast(
        &mut self, left: &ProgramNode, right: &ProgramNode, batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<KernelInputs<BatchValue>> {
        let left_first = run_step::defer_nonnull_cast_left_first(is_nonnull_cast(left), is_nonnull_cast(right));
        let (first, second) = calls_step::evaluation_order(left_first, left, right);
        let initial = self.eval_vector(first, batch, mask, ctx)?;
        let subsequent = if is_nonnull_cast(second) {
            self.eval_demanded(second, batch, mask, &initial.present(mask.len()), ctx)?
        } else {
            self.eval_vector(second, batch, mask, ctx)?
        };
        let (left, right) = calls_step::evaluation_order(left_first, initial, subsequent);
        Ok(KernelInputs::Binary([left, right]))
    }
}

pub(in crate::run) fn evaluated_for_null(policy: EvaluationPolicy, args: &[ProgramNode]) -> Option<usize> {
    calls_step::evaluated_for_null(
        skipped_literal_null_index(policy.literal_null, args),
        policy.access == OperandAccess::AlwaysNull,
        policy.literal_null == LiteralNull::SelectAll,
        args.iter().any(is_null_literal),
        args.len(),
    )
}

/// Whether `nil` is written as NULL beside an operand that never is.
pub(in crate::run) fn differs_from_null(nil: &ProgramNode, other: &ProgramNode) -> bool {
    run_step::null_equality_static_true(
        is_null_literal(nil),
        *other.data_type() == LogicalType::Nothing,
        other.data_type().nullable(),
        selects_payload(other),
    )
}

/// The rows of `input` that hold a finite number.
fn finite_rows(input: &BatchValue, len: usize, ctx: &EvalContext<'_>) -> Result<arrow_buffer::BooleanBuffer> {
    let mut finite = BooleanBufferBuilder::new(len);
    for row in 0..len {
        if run_step::cancellation_check_due(row) {
            ctx.check_cancelled()?;
        }
        finite.append(rtdb_storage_encoding::numeric::number(input.read_ref(row)?.as_ref()).is_some_and(f64::is_finite));
    }
    Ok(finite.finish())
}

#[cfg(test)]
#[test]
fn inline_policy_inputs_keep_argument_positions_and_skip_undemanded_parameters() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_plan::{Expr, Schema, parameters::{BoundParameters, ParameterIndex}};

    let effects = DeterministicEffects::new(Seed(39), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = crate::tests::test_ctx(&effects, &budget, &scope, &[]);
    let batch = ColumnBatch::with_column_capacity(3, 0, &budget).unwrap();
    let params = BoundParameters::empty();
    let program = Program::bind_builtin(&Expr::Literal(Value::Null), &Schema::default()).unwrap();
    let mut run = ProgramRun::with_builtins(&program, &params);
    let literal = |value: Value| ProgramNode::Lowered(LoweredNode::Literal { data_type: value.logical_type(), value });
    let missing = || ProgramNode::Lowered(LoweredNode::Parameter { index: ParameterIndex(0), data_type: LogicalType::Nothing });
    let mut read = |order, args: &[ProgramNode]| run.policy_inputs(order, args, &batch, &RowMask::All(3), &ctx).unwrap();
    let values = read(ArgumentOrder::FiniteFirst, &[literal(Value::F64(f64::INFINITY)), missing()]);
    assert!(matches!(values, KernelInputs::Binary([BatchValue::Scalar(Value::F64(n)), BatchValue::Scalar(Value::Null)]) if n.is_infinite()));
    let values = read(ArgumentOrder::PresentSecond, &[missing(), literal(Value::Null)]);
    assert!(values.as_slice().iter().all(|arg| matches!(arg, BatchValue::Scalar(Value::Null))));
    for order in [ArgumentOrder::DeferNonNullCast, ArgumentOrder::IntervalOriginSource, ArgumentOrder::Eager] {
        let pair = read(order, &[literal(Value::I64(4)), literal(Value::I64(7))]);
        assert!(matches!(pair, KernelInputs::Binary([BatchValue::Scalar(Value::I64(4)), BatchValue::Scalar(Value::I64(7))])));
    }
    let triple = read(ArgumentOrder::IntervalOriginSource, &[literal(Value::I64(4)), missing(), literal(Value::Null)]);
    assert!(matches!(triple.as_slice(), [BatchValue::Scalar(Value::I64(4)), BatchValue::Scalar(Value::Null), BatchValue::Scalar(Value::Null)]));
}
