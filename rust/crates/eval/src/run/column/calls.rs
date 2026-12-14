use arrow_buffer::BooleanBuffer;

use super::*;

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
        let len = mask.len();
        let _scratch = bitmap_scratch(len, ctx)?;
        match policy.access {
            OperandAccess::Array(access) => {
                if let Some(values) =
                    self.eval_array_call(access, args, EvalInput::Batch(batch), mask, ctx)
                {
                    return build_values(ty, &values?, ctx).map(BatchValue::Array);
                }
            }
            OperandAccess::RegexPatternFirst => {
                return self.eval_vector_regex(args, batch, mask, ctx);
            }
            OperandAccess::ParameterEntityId if matches!(args, [ProgramNode::Lowered(LoweredNode::Parameter { index, .. })] if self.parameters.parameter_arrow_cell(*index).is_some()) =>
            {
                let values =
                    self.eval_call(dispatch, args, ty, EvalInput::Batch(batch), mask, ctx)?;
                return build_values(ty, &values, ctx).map(BatchValue::Array);
            }
            OperandAccess::NumericType if matches!(args, [arg] if !requires_numeric_payload(arg)) =>
            {
                return Ok(BatchValue::Scalar(Value::Null));
            }
            OperandAccess::NullEquality
                if matches!(args, [left, right]
                if (is_null_literal(left) && statically_present(right)) || (is_null_literal(right) && statically_present(left))) =>
            {
                return Ok(BatchValue::Scalar(Value::Bool(true)));
            }
            OperandAccess::NullOrdering { first }
                if let [left, right] = args
                    && (is_null_literal(left) || is_null_literal(right)) =>
            {
                let (other, null_first) = if is_null_literal(left) {
                    (right, true)
                } else {
                    (left, false)
                };
                let nonnull = if null_first == first { -1 } else { 1 };
                if statically_present(other) {
                    return Ok(BatchValue::Scalar(Value::I32(nonnull)));
                }
                let other = self.eval_vector(other, batch, mask, ctx)?;
                let present = other.present(len);
                let result = arrow_array::Int32Array::from_iter_values(
                    present.iter().map(|valid| if valid { nonnull } else { 0 }),
                );
                return Vector::from_arrow(Arc::new(result), ctx).map(BatchValue::Array);
            }
            OperandAccess::NullIf if let [left, right] = args => {
                let left = self.eval_vector(left, batch, mask, ctx)?;
                let demand = left.present(len);
                let compared =
                    self.compare_candidate(BinaryOp::Eq, &left, right, batch, mask, &demand, ctx)?;
                let keep =
                    selection::lift_bits(&demand, compared.iter().map(|value| value != Some(true)));
                let picked = left.pick(&keep.set_indices().collect::<Vec<_>>(), ctx)?;
                return merge_vectors(len, ty, vec![SelectedPiece::new(&keep, picked, ctx)?], ctx);
            }
            _ => {}
        }
        let skipped = match policy.literal_null {
            LiteralNull::Kernel | LiteralNull::SelectAll => None,
            LiteralNull::SkipAll => args.iter().any(is_null_literal).then_some(0),
            LiteralNull::SelectBeforeFirst => args.iter().position(is_null_literal),
            LiteralNull::SelectBeforePrefix(prefix) => {
                args.iter().take(prefix).position(is_null_literal)
            }
        };
        let skipped = skipped.or_else(|| {
            (policy.access == OperandAccess::AlwaysNull
                || policy.literal_null == LiteralNull::SelectAll
                    && args.iter().any(is_null_literal))
            .then_some(args.len())
        });
        if let Some(end) = skipped {
            for arg in args[..end].iter().filter(|arg| selects_payload(arg)) {
                self.eval_vector(arg, batch, mask, ctx)?;
            }
            return Ok(BatchValue::Scalar(Value::Null));
        }
        let inputs = match (policy.order, args) {
            (ArgumentOrder::FiniteFirst, [input, scale]) => {
                let input = self.eval_vector(input, batch, mask, ctx)?;
                let mut finite = BooleanBufferBuilder::new(len);
                for i in 0..len {
                    if i & 0x3ff == 0 {
                        ctx.check_cancelled()?;
                    }
                    finite.append(
                        rtdb_value::numeric::number(&input.read(i)?).is_some_and(f64::is_finite),
                    );
                }
                let scale = self.eval_demanded(scale, batch, mask, &finite.finish(), ctx)?;
                vec![input, scale]
            }
            (ArgumentOrder::PresentSecond, [base, input]) => {
                let input = self.eval_vector(input, batch, mask, ctx)?;
                let base = self.eval_demanded(base, batch, mask, &input.present(len), ctx)?;
                vec![base, input]
            }
            (ArgumentOrder::IntervalOriginSource, [stride, source, origin @ ..]) => {
                let stride = self.eval_vector(stride, batch, mask, ctx)?;
                let origin = origin
                    .first()
                    .map(|origin| self.eval_vector(origin, batch, mask, ctx))
                    .transpose()?;
                let present = stride.present(len);
                let demand = origin
                    .as_ref()
                    .map_or_else(|| present.clone(), |origin| &present & &origin.present(len));
                let source = self.eval_demanded(source, batch, mask, &demand, ctx)?;
                let mut inputs = vec![stride, source];
                inputs.extend(origin);
                inputs
            }
            (ArgumentOrder::DeferNonNullCast, [left, right]) => {
                let deferred = |node: &ProgramNode| matches!(node, ProgramNode::Lowered(LoweredNode::Cast { input, .. }) if !input.data_type().nullable());
                let left_first = !deferred(left) || deferred(right);
                let (first, second) = if left_first {
                    (left, right)
                } else {
                    (right, left)
                };
                let initial = self.eval_vector(first, batch, mask, ctx)?;
                let subsequent = if deferred(second) {
                    self.eval_demanded(second, batch, mask, &initial.present(len), ctx)?
                } else {
                    self.eval_vector(second, batch, mask, ctx)?
                };
                if left_first {
                    vec![initial, subsequent]
                } else {
                    vec![subsequent, initial]
                }
            }
            (ArgumentOrder::UntilNull, _) => {
                let mut demand = BooleanBuffer::new_set(len);
                let mut inputs = Vec::with_capacity(args.len());
                for arg in args {
                    let value = self.eval_demanded(arg, batch, mask, &demand, ctx)?;
                    demand = &demand & &value.present(len);
                    inputs.push(value);
                }
                inputs
            }
            _ => args
                .iter()
                .map(|arg| self.eval_vector(arg, batch, mask, ctx))
                .collect::<Result<Vec<_>>>()?,
        };
        self.invoke_kernel(dispatch, &inputs, ty, len, ctx)
    }
}
