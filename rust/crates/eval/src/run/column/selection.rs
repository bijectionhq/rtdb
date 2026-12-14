use arrow_buffer::BooleanBuffer;

use super::*;

pub(super) struct ActiveRows<'a> {
    rows: std::borrow::Cow<'a, RowMask>,
    _charge: Option<Arc<MemoryReservation>>,
}

impl std::ops::Deref for ActiveRows<'_> {
    type Target = RowMask;

    fn deref(&self) -> &RowMask {
        &self.rows
    }
}

pub(super) fn filtered_mask<'a>(
    mask: &'a RowMask,
    bits: &BooleanBuffer,
    ctx: &EvalContext<'_>,
) -> Result<ActiveRows<'a>> {
    debug_assert_eq!(mask.len(), bits.len());
    let count = bits.count_set_bits();
    if count == mask.len() {
        return Ok(ActiveRows {
            rows: std::borrow::Cow::Borrowed(mask),
            _charge: None,
        });
    }
    let charge = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        count,
        size_of::<usize>(),
    )?)?;
    let mut rows = Vec::with_capacity(count);
    rows.extend(
        mask.iter()
            .zip(bits.iter())
            .filter_map(|(row, keep)| keep.then_some(row)),
    );
    Ok(ActiveRows {
        rows: std::borrow::Cow::Owned(RowMask::Indices(rows)),
        _charge: Some(charge),
    })
}

pub(super) struct SelectedPiece {
    positions: Vec<usize>,
    value: BatchValue,
    _charge: Arc<MemoryReservation>,
}

impl SelectedPiece {
    pub(super) fn new(
        bits: &BooleanBuffer,
        value: BatchValue,
        ctx: &EvalContext<'_>,
    ) -> Result<Self> {
        let count = bits.count_set_bits();
        let charge = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
            count,
            size_of::<usize>(),
        )?)?;
        let mut positions = Vec::with_capacity(count);
        positions.extend(bits.set_indices());
        Ok(Self {
            positions,
            value,
            _charge: charge,
        })
    }
}

pub(super) fn merge_vectors(
    len: usize,
    declared: &LogicalType,
    mut pieces: Vec<SelectedPiece>,
    ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    pieces.retain(|piece| !piece.positions.is_empty());
    if pieces.is_empty() {
        return Ok(BatchValue::Scalar(Value::Null));
    }
    if pieces.len() == 1 && pieces[0].positions.len() == len {
        return Ok(pieces.pop().expect("one complete result piece").value);
    }
    let covered = pieces
        .iter()
        .map(|piece| piece.positions.len())
        .sum::<usize>();
    let logical = pieces.iter().fold(declared.clone(), |ty, piece| {
        ty.join(&match &piece.value {
            BatchValue::Scalar(value) => value.logical_type(),
            BatchValue::Array(vector) => vector.logical.clone(),
        })
    });
    let logical = if covered < len {
        logical.maybe()
    } else {
        logical
    };
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        len,
        size_of::<(usize, usize)>(),
    )?)?;
    let mut picks = vec![(0, 0); len];
    let mut columns = Vec::with_capacity(pieces.len() + usize::from(covered < len));
    if covered < len {
        columns.push(BatchValue::Scalar(Value::Null).materialize(&logical, 1, ctx)?);
    }
    for piece in pieces {
        let source = columns.len();
        for (offset, row) in piece.positions.iter().copied().enumerate() {
            picks[row] = (source, offset);
        }
        columns.push(
            piece
                .value
                .materialize(&logical, piece.positions.len(), ctx)?,
        );
    }
    let arrays = columns
        .iter()
        .map(|vector| vector.column.array().as_ref())
        .collect::<Vec<_>>();
    let bound = kernel::interleave_arrays_bound(&arrays, &picks)?;
    let result = kernel::run_bounded_array(&[], bound, ctx.budget, || {
        rtdb_columnar::copy_selected_cells(&arrays, &picks)
    })?;
    Vector::new(ChargedColumn::shared(Arc::clone(result.array())), logical).map(BatchValue::Array)
}

impl ProgramRun<'_> {
    pub(super) fn eval_vector_selection(
        &mut self,
        node: &SelectionNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let _scratch = bitmap_scratch(mask.len(), ctx)?;
        let len = mask.len();
        match node {
            SelectionNode::Case {
                branches,
                otherwise,
                data_type,
            } => {
                if branches.iter().any(|(condition, value)| {
                    !order_independent(condition) || !order_independent(value)
                }) || !order_independent(otherwise)
                {
                    return evaluate_rows(data_type, len, ctx, {
                        let mut rows = mask.iter();
                        move |_| {
                            let row = RowMask::One(rows.next().expect("one active row"));
                            for (test, value) in branches {
                                let test = self.eval_vector(test, batch, &row, ctx)?;
                                if matches!(test.read(0)?, Value::Bool(true)) {
                                    return self.eval_vector(value, batch, &row, ctx)?.read(0);
                                }
                            }
                            self.eval_vector(otherwise, batch, &row, ctx)?.read(0)
                        }
                    });
                }
                self.eval_vector_case(None, branches, otherwise, data_type, batch, mask, ctx)
            }
            SelectionNode::SimpleCase {
                operand,
                branches,
                otherwise,
                data_type,
            } => {
                let operand = self.eval_vector(operand, batch, mask, ctx)?;
                self.eval_vector_case(
                    Some(&operand),
                    branches,
                    otherwise,
                    data_type,
                    batch,
                    mask,
                    ctx,
                )
            }
            SelectionNode::Coalesce { items, data_type } => {
                let mut remaining = BooleanBuffer::new_set(len);
                let mut pieces = Vec::with_capacity(items.len());
                for item in items {
                    if remaining.count_set_bits() == 0 {
                        break;
                    }
                    let active = filtered_mask(mask, &remaining, ctx)?;
                    let value = self.eval_vector(item, batch, &active, ctx)?;
                    let present = value.present(active.len());
                    let taken = lift_bits(&remaining, present.iter());
                    remaining = &remaining & &!&taken;
                    if taken.count_set_bits() != 0 {
                        let positions = present.set_indices().collect::<Vec<_>>();
                        pieces.push(SelectedPiece::new(
                            &taken,
                            value.pick(&positions, ctx)?,
                            ctx,
                        )?);
                    }
                }
                merge_vectors(len, data_type, pieces, ctx)
            }
            SelectionNode::And { left, right, .. } | SelectionNode::Or { left, right, .. } => {
                let and = matches!(node, SelectionNode::And { .. });
                let message = if and {
                    "AND requires boolean operands"
                } else {
                    "OR requires boolean operands"
                };
                let left = self
                    .eval_vector(left, batch, mask, ctx)?
                    .boolean(len, ctx, message)?;
                let demand =
                    BooleanBuffer::collect_bool(len, |i| left.is_null(i) || left.value(i) == and);
                let right = self
                    .eval_demanded(right, batch, mask, &demand, ctx)?
                    .boolean(len, ctx, message)?;
                boolean_result(kleene(&left, &right, and)?, ctx)
            }
            SelectionNode::In {
                input,
                values,
                negated,
                ..
            } => {
                let lhs = self.eval_vector(input, batch, mask, ctx)?;
                let mut state = BooleanArray::new(BooleanBuffer::new_unset(len), None);
                for candidate in values {
                    let matched = true_bits(&state);
                    let demand = !&matched;
                    if demand.count_set_bits() == 0 {
                        break;
                    }
                    let compared = self.compare_candidate(
                        BinaryOp::Eq,
                        &lhs,
                        candidate,
                        batch,
                        mask,
                        &demand,
                        ctx,
                    )?;
                    state = kleene(&state, &expand_boolean(&demand, &compared), false)?;
                }
                if *negated {
                    state =
                        arrow_arith::boolean::not(&state).map_err(rtdb_columnar::arrow_error)?;
                }
                boolean_result(state, ctx)
            }
            SelectionNode::Between {
                operand,
                low,
                high,
                symmetric,
                ..
            } => {
                let operand = self.eval_vector(operand, batch, mask, ctx)?;
                let active = operand.present(len);
                let forward =
                    self.compare_bounds(&operand, low, high, batch, mask, &active, ctx)?;
                let result = if *symmetric {
                    let reverse = &active & &!&true_bits(&forward);
                    let backward =
                        self.compare_bounds(&operand, high, low, batch, mask, &reverse, ctx)?;
                    kleene(&forward, &backward, false)?
                } else {
                    forward
                };
                boolean_result(result, ctx)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_vector_case(
        &mut self,
        operand: Option<&BatchValue>,
        branches: &[(ProgramNode, ProgramNode)],
        otherwise: &ProgramNode,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let len = mask.len();
        let mut remaining = operand.map_or_else(
            || BooleanBuffer::new_set(len),
            |operand| operand.present(len),
        );
        let mut otherwise_rows = !&remaining;
        let mut pieces = Vec::with_capacity(branches.len() + 1);
        for (test, value) in branches {
            if remaining.count_set_bits() == 0 {
                break;
            }
            let active = filtered_mask(mask, &remaining, ctx)?;
            let decisions = if let Some(operand) = operand {
                self.compare_candidate(BinaryOp::Eq, operand, test, batch, mask, &remaining, ctx)?
            } else {
                let test = self.eval_vector(test, batch, &active, ctx)?;
                case_truth(&test, active.len(), ctx)?
            };
            let taken = lift_bits(&remaining, true_bits(&decisions).iter());
            remaining = &remaining & &!&taken;
            if taken.count_set_bits() > 0 {
                let rows = filtered_mask(mask, &taken, ctx)?;
                let value = self.eval_vector(value, batch, &rows, ctx)?;
                pieces.push(SelectedPiece::new(&taken, value, ctx)?);
            }
        }
        otherwise_rows = &otherwise_rows | &remaining;
        if otherwise_rows.count_set_bits() > 0 {
            let rows = filtered_mask(mask, &otherwise_rows, ctx)?;
            let value = self.eval_vector(otherwise, batch, &rows, ctx)?;
            pieces.push(SelectedPiece::new(&otherwise_rows, value, ctx)?);
        }
        merge_vectors(len, ty, pieces, ctx)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn compare_candidate(
        &mut self,
        op: BinaryOp,
        lhs: &BatchValue,
        rhs: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        demand: &BooleanBuffer,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let active = filtered_mask(mask, demand, ctx)?;
        if active.is_empty() {
            return Ok(BooleanArray::new_null(0));
        }
        let rhs = self.eval_vector(rhs, batch, &active, ctx)?;
        let left = lhs.pick(&demand.set_indices().collect::<Vec<_>>(), ctx)?;
        if arrow_comparable(&left, &rhs)? {
            return compare_vectors(op, &left, &rhs, active.len(), ctx)?.boolean(
                active.len(),
                ctx,
                "Comparison must return a boolean",
            );
        }
        let mut builder = arrow_array::builder::BooleanBuilder::with_capacity(active.len());
        for pos in 0..active.len() {
            if pos & 0x3ff == 0 {
                ctx.check_cancelled()?;
            }
            let (left, right) = (left.read(pos)?, rhs.read(pos)?);
            let result = if is_null(&left) || is_null(&right) {
                None
            } else if op == BinaryOp::Eq {
                membership_comparison(&left, &right, ctx)?
            } else {
                let order = compare_predicate_values(&left, &right, ctx.timezone)?;
                Some(if op == BinaryOp::GtEq {
                    order != Ordering::Less
                } else {
                    order != Ordering::Greater
                })
            };
            builder.append_option(result);
        }
        Ok(builder.finish())
    }

    #[allow(clippy::too_many_arguments)]
    fn compare_bounds(
        &mut self,
        lhs: &BatchValue,
        low: &ProgramNode,
        high: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        demand: &BooleanBuffer,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let lower = self.compare_candidate(BinaryOp::GtEq, lhs, low, batch, mask, demand, ctx)?;
        let upper_rows = lift_bits(demand, lower.iter().map(|value| value != Some(false)));
        let upper =
            self.compare_candidate(BinaryOp::LtEq, lhs, high, batch, mask, &upper_rows, ctx)?;
        kleene(
            &expand_boolean(demand, &lower),
            &expand_boolean(&upper_rows, &upper),
            true,
        )
    }
}

fn order_independent(node: &ProgramNode) -> bool {
    match node {
        ProgramNode::Lowered(LoweredNode::Literal { .. } | LoweredNode::Column { .. }) => true,
        ProgramNode::Lowered(LoweredNode::Unary {
            op:
                UnaryOp::IsNull
                | UnaryOp::IsNotNull
                | UnaryOp::IsUnknown
                | UnaryOp::IsTrue
                | UnaryOp::IsFalse,
            input,
            ..
        }) => order_independent(input),
        ProgramNode::Lowered(LoweredNode::Binary {
            op, left, right, ..
        }) if is_comparison(*op) => {
            let lhs = left
                .data_type()
                .legs()
                .into_iter()
                .find(|ty| *ty != LogicalType::Null);
            let rhs = right
                .data_type()
                .legs()
                .into_iter()
                .find(|ty| *ty != LogicalType::Null);
            matches!(
                lhs,
                Some(LogicalType::Scalar(
                    ScalarType::I8
                        | ScalarType::I16
                        | ScalarType::I32
                        | ScalarType::I64
                        | ScalarType::Bool
                        | ScalarType::Utf8
                ))
            ) && lhs == rhs
                && left.data_type().legs().len() <= 1 + usize::from(left.data_type().nullable())
                && right.data_type().legs().len() <= 1 + usize::from(right.data_type().nullable())
                && order_independent(left)
                && order_independent(right)
        }
        _ => false,
    }
}

fn case_truth(value: &BatchValue, len: usize, ctx: &EvalContext<'_>) -> Result<BooleanArray> {
    if matches!(value.physical_type()?, DataType::Boolean | DataType::Null) {
        return value.boolean(len, ctx, "CASE requires a boolean condition");
    }
    let mut builder = BooleanBufferBuilder::new(len);
    for row in 0..len {
        if row & 0x3ff == 0 {
            ctx.check_cancelled()?;
        }
        builder.append(matches!(value.read(row)?, Value::Bool(true)));
    }
    Ok(BooleanArray::new(builder.finish(), None))
}

fn true_bits(array: &BooleanArray) -> BooleanBuffer {
    match array.nulls() {
        Some(nulls) => array.values() & nulls.inner(),
        None => array.values().clone(),
    }
}

pub(super) fn lift_bits(
    active: &BooleanBuffer,
    mut bits: impl Iterator<Item = bool>,
) -> BooleanBuffer {
    BooleanBuffer::collect_bool(active.len(), |row| {
        active.value(row) && bits.next().expect("one decision for each active row")
    })
}

fn expand_boolean(active: &BooleanBuffer, values: &BooleanArray) -> BooleanArray {
    let mut values = values.iter();
    let mut builder = arrow_array::builder::BooleanBuilder::with_capacity(active.len());
    for present in active.iter() {
        builder.append_option(if present {
            values.next().expect("one value for each active row")
        } else {
            None
        });
    }
    builder.finish()
}

fn kleene(left: &BooleanArray, right: &BooleanArray, and: bool) -> Result<BooleanArray> {
    let result = if and {
        arrow_arith::boolean::and_kleene(left, right)
    } else {
        arrow_arith::boolean::or_kleene(left, right)
    };
    result.map_err(rtdb_columnar::arrow_error)
}
