use std::borrow::Cow;

use rtdb_lang::functions::collection::{array_bound_value, sql_array_bound_value, sql_trim_array_length, trim_array_length};
use rtdb_lang::{CastPlan, CastTarget, kernel::{ArrayAccess, OperandAccess}};
use rtdb_value::errors::OVERFLOW_ERROR;

use super::*;

struct ArrayInput<'a> {
    len: usize,
    contents: ArrayContents<'a>,
}

enum ArrayContents<'a> {
    Constructed(&'a [ProgramNode]),
    Materialized(ListValue),
    Cast {
        source: Box<ArrayInput<'a>>,
        plan: &'a CastPlan,
    },
    Trimmed(Box<ArrayInput<'a>>),
}

fn list_cast(input: &ProgramNode, plan: &CastPlan) -> bool {
    matches!(plan.target, CastTarget::List(_))
        && input
            .data_type()
            .legs()
            .iter()
            .all(|leg| matches!(leg, LogicalType::List { .. } | LogicalType::Null))
}

/// The trim that `dispatch` is.
fn trim_access(dispatch: &rtdb_lang::ComputeDispatch) -> Option<ArrayAccess> {
    match dispatch.evaluation_policy().access {
        OperandAccess::Array(trim @ (ArrayAccess::Trim | ArrayAccess::SqlTrim)) => Some(trim),
        _ => None,
    }
}

fn deferred_array(node: &ProgramNode) -> bool {
    match unwrap_run_const(node) {
        ProgramNode::Lowered(LoweredNode::List { .. }) => true,
        ProgramNode::Lowered(LoweredNode::Call { dispatch, .. })
        | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, .. }) => {
            dispatch.scalar_id() == rtdb_lang::ScalarId::RangeBins
                || trim_access(dispatch).is_some()
        }
        ProgramNode::Lowered(LoweredNode::Cast { input, plan }) => list_cast(input, plan),
        _ => false,
    }
}

fn checked_length(len: usize) -> Result<i32> {
    i32::try_from(len).map_err(|_| {
        Anomaly::from_code(
            OVERFLOW_ERROR,
            "data exception - overflow error",
        )
    })
}

fn not_a_list() -> Anomaly {
    Anomaly::from_code(
        rtdb_columnar::errors::PAGE_OUTSIDE_DECLARED_TYPE,
        "An array operand is not a list",
    )
}

impl ProgramRun<'_> {
    pub(super) fn eval_array_call(
        &mut self,
        access: ArrayAccess,
        args: &[ProgramNode],
        input: EvalInput<'_>,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Option<Result<Vec<Value>>> {
        use ArrayAccess as A;
        let [array, rest @ ..] = args else {
            return None;
        };
        if !matches!(access, A::Trim | A::SqlTrim) && !deferred_array(array) {
            return None;
        }
        Some(
            mask.iter()
                .map(|row| {
                    ctx.check_cancelled()?;
                    let row = RowMask::One(row);
                    match (access, rest) {
                        (A::Trim | A::SqlTrim, [count]) => {
                            match self.prepare_trim(access, array, count, input, &row, ctx, true)? {
                                Some(array) => {
                                    let len = array.len;
                                    self.materialize_array(array, len, input, &row, ctx)
                                }
                                None => Ok(Value::Null),
                            }
                        }
                        (A::Cardinality, []) => self
                            .prepare_array(array, input, &row, ctx)?
                            .map_or(Ok(Value::Null), |array| {
                                checked_length(array.len).map(Value::I32)
                            }),
                        (A::Length | A::Lower | A::Upper, [dimension]) => {
                            let array = self.prepare_array(array, input, &row, ctx)?;
                            let dimension = self.array_operand(dimension, input, &row, ctx)?;
                            array_bound_value(
                                array.map(|array| array.len),
                                &dimension,
                                access == A::Lower,
                            )
                        }
                        (A::SqlLower | A::SqlUpper, [dimension]) => {
                            let array = self.prepare_array(array, input, &row, ctx)?;
                            let dimension = self.array_operand(dimension, input, &row, ctx)?;
                            sql_array_bound_value(
                                array.map(|array| array.len),
                                &dimension,
                                access == A::SqlLower,
                            )
                        }
                        (A::Element, [index]) => {
                            let index = self.array_operand(index, input, &row, ctx)?;
                            if is_null(&index) {
                                return Ok(Value::Null);
                            }
                            let index = integer(&index).ok_or_else(|| {
                                Anomaly::from_code(
                                    rtdb_lang::errors::FUNCTION_TYPE_MISMATCH,
                                    "NTH index must be integer",
                                )
                            })?;
                            let Ok(index) = usize::try_from(index) else {
                                return Ok(Value::Null);
                            };
                            match self.prepare_array(array, input, &row, ctx)? {
                                Some(array) => self.array_element(array, index, input, &row, ctx),
                                None => Ok(Value::Null),
                            }
                        }
                        _ => Err(Anomaly::from_code(
                            rtdb_lang::errors::ARITY,
                            "Invalid array call arity",
                        )),
                    }
                })
                .collect(),
        )
    }

    fn array_operand(
        &mut self,
        node: &ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        self.eval_node_masked(node, input, row, ctx)?
            .pop()
            .ok_or_else(row_missing)
    }

    fn prepare_array<'a>(
        &mut self,
        node: &'a ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<ArrayInput<'a>>> {
        match unwrap_run_const(node) {
            ProgramNode::Lowered(LoweredNode::List { items, .. }) => {
                return Ok(Some(ArrayInput {
                    len: items.len(),
                    contents: ArrayContents::Constructed(items),
                }));
            }
            ProgramNode::Lowered(LoweredNode::Cast {
                input: source,
                plan,
            }) if list_cast(source, plan) => {
                return Ok(self
                    .prepare_array(source, input, row, ctx)?
                    .map(|source| ArrayInput {
                        len: source.len,
                        contents: ArrayContents::Cast {
                            source: Box::new(source),
                            plan,
                        },
                    }));
            }
            ProgramNode::Lowered(LoweredNode::Call { dispatch, args, .. })
            | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, .. })
                if trim_access(dispatch).is_some() =>
            {
                let (Some(trim), [array, count]) = (trim_access(dispatch), args.as_slice()) else {
                    return Err(Anomaly::from_code(
                        rtdb_lang::errors::ARITY,
                        "Invalid array call arity",
                    ));
                };
                return self.prepare_trim(trim, array, count, input, row, ctx, false);
            }
            _ => {}
        }
        let value = match unwrap_run_const(node) {
            ProgramNode::Lowered(LoweredNode::Call { dispatch, args, result_type })
            | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, result_type })
                if dispatch.scalar_id() == rtdb_lang::ScalarId::RangeBins =>
            {
                // Keep the compact time-bin list until the array consumer asks for its contents.
                self.eval_call(dispatch, args, result_type, input, row, ctx)?
                    .pop().ok_or_else(row_missing)?
            }
            _ => self.array_operand(node, input, row, ctx)?,
        };
        let list = match value {
            Value::List(list) | Value::FixedSizeList(list) => list,
            Value::Set(values) => ListValue::from(values),
            Value::Null | Value::Undefined => return Ok(None),
            _ => {
                return Err(Anomaly::from_code(
                    rtdb_lang::errors::FUNCTION_TYPE_MISMATCH,
                    "Expected an array operand",
                ));
            }
        };
        Ok(Some(ArrayInput {
            len: list.len(),
            contents: ArrayContents::Materialized(list),
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_trim<'a>(
        &mut self,
        trim: ArrayAccess,
        array: &'a ProgramNode,
        count: &ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
        materialize: bool,
    ) -> Result<Option<ArrayInput<'a>>> {
        let array = self.prepare_array(array, input, row, ctx)?;
        let count = if let Some(array) = &array
            && materialize
            && let Err(overflow) = checked_length(array.len)
        {
            self.trim_count_before_overflow(count, input, row, ctx, overflow)?
        } else {
            self.array_operand(count, input, row, ctx)?
        };
        let Some(array) = array.filter(|_| !is_null(&count)) else {
            return Ok(None);
        };
        let len = match trim {
            ArrayAccess::SqlTrim => sql_trim_array_length(array.len, &count)?,
            _ => trim_array_length(array.len, &count)?,
        };
        Ok(Some(ArrayInput {
            len,
            contents: ArrayContents::Trimmed(Box::new(array)),
        }))
    }

    /// Selects the count continuation before demanding the oversized source. A selected
    /// non-null terminal makes the source mandatory before its count payload is evaluated.
    fn trim_count_before_overflow(
        &mut self,
        count: &ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
        overflow: Anomaly,
    ) -> Result<Value> {
        match unwrap_run_const(count) {
            ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Case {
                branches,
                otherwise,
                ..
            })) => {
                let branch = self.selected_case_branch(branches, otherwise, input, row, ctx)?;
                if !count.data_type().nullable() {
                    return self.trim_count_before_overflow(branch, input, row, ctx, overflow);
                }
                let value = self.array_operand(branch, input, row, ctx)?;
                if is_null(&value) {
                    Ok(Value::Null)
                } else {
                    Err(overflow)
                }
            }
            ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Coalesce {
                items, ..
            })) => {
                let Some((last, candidates)) = items.split_last() else {
                    return Ok(Value::Null);
                };
                for candidate in candidates {
                    if !is_null(&self.array_operand(candidate, input, row, ctx)?) {
                        return Err(overflow);
                    }
                }
                self.trim_count_before_overflow(last, input, row, ctx, overflow)
            }
            _ if count.data_type().nullable() => {
                let value = self.array_operand(count, input, row, ctx)?;
                if is_null(&value) {
                    Ok(Value::Null)
                } else {
                    Err(overflow)
                }
            }
            _ => Err(overflow),
        }
    }

    fn materialize_array(
        &mut self,
        array: ArrayInput<'_>,
        limit: usize,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let len = limit.min(array.len);
        checked_length(len)?;
        let items = match array.contents {
            ArrayContents::Materialized(list) if len == list.len() => return Ok(Value::List(list)),
            ArrayContents::Materialized(list) => {
                if let Some(list) = list.slice_packed(0, len) {
                    return Ok(Value::List(list));
                }
                ctx.allocation
                    .reserve(rtdb_budget::allocation::checked_mul(
                        len,
                        std::mem::size_of::<Value>(),
                    )?)?;
                list.iter().take(len).map(Cow::into_owned).collect()
            }
            ArrayContents::Constructed(items) => {
                ctx.allocation
                    .reserve(rtdb_budget::allocation::checked_mul(
                        len,
                        std::mem::size_of::<Value>(),
                    )?)?;
                items
                    .iter()
                    .take(len)
                    .map(|item| self.array_operand(item, input, row, ctx))
                    .collect::<Result<Vec<_>>>()?
            }
            ArrayContents::Cast { source, plan } => {
                let prefix = self.materialize_array(*source, len, input, row, ctx)?;
                return plan.apply_value(&prefix, ctx);
            }
            ArrayContents::Trimmed(source) => {
                let source_len = source.len;
                let value = self.materialize_array(*source, len, input, row, ctx)?;
                if len <= source_len {
                    return Ok(value);
                }
                ctx.allocation
                    .reserve(rtdb_budget::allocation::checked_mul(
                        len,
                        std::mem::size_of::<Value>(),
                    )?)?;
                let Value::List(list) = value else {
                    return Err(not_a_list());
                };
                let mut items = list.into_values();
                items.resize(len, Value::Null);
                items
            }
        };
        Ok(Value::list(items))
    }

    fn array_element(
        &mut self,
        array: ArrayInput<'_>,
        index: usize,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        if index >= array.len {
            return Ok(Value::Null);
        }
        match array.contents {
            ArrayContents::Constructed(items) => match items.get(index) {
                Some(item) => self.array_operand(item, input, row, ctx),
                None => Ok(Value::Null),
            },
            ArrayContents::Materialized(items) => {
                Ok(items.get(index).map_or(Value::Null, Cow::into_owned))
            }
            ArrayContents::Trimmed(source) => self.array_element(*source, index, input, row, ctx),
            ArrayContents::Cast { source, plan } => {
                let value = self.array_element(*source, index, input, row, ctx)?;
                let singleton = Value::list(vec![value]);
                let cast = plan.apply_value(&singleton, ctx)?;
                let Value::List(cast) = cast else {
                    return Err(not_a_list());
                };
                cast.get(0).map(Cow::into_owned).ok_or_else(row_missing)
            }
        }
    }
}
