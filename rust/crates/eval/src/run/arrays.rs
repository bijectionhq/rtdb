use std::borrow::Cow;

use rtdb_lang::functions::collection::{array_bound_value, sql_array_bound_value, sql_trim_array_length, trim_array_length};
use rtdb_lang::{CastPlan, CastTarget, kernel::{ArrayAccess, OperandAccess}};
use rtdb_value::errors::OVERFLOW_ERROR;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod array_step;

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

fn is_range_bins(dispatch: &rtdb_lang::ComputeDispatch) -> bool {
    dispatch.scalar_id() == rtdb_lang::ScalarId::RangeBins
}

fn deferred_array(node: &ProgramNode) -> bool {
    match unwrap_run_const(node) {
        ProgramNode::Lowered(LoweredNode::List { .. }) => true,
        ProgramNode::Lowered(LoweredNode::Call { dispatch, .. })
        | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, .. }) => {
            array_step::defers_call(is_range_bins(dispatch), trim_access(dispatch).is_some())
        }
        ProgramNode::Lowered(LoweredNode::Cast { input, plan }) => list_cast(input, plan),
        _ => false,
    }
}

fn checked_length(len: usize) -> Result<i32> {
    array_step::signed_length(len).ok_or_else(length_overflow)
}

fn length_overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

fn not_a_list() -> Anomaly {
    Anomaly::from_code(
        rtdb_columnar::errors::PAGE_OUTSIDE_DECLARED_TYPE,
        "An array operand is not a list",
    )
}

fn invalid_arity() -> Anomaly {
    Anomaly::from_code(rtdb_lang::errors::ARITY, "Invalid array call arity")
}

/// The list that an evaluated operand is, or none for a null.
fn list_operand<'a>(value: Value) -> Result<Option<ArrayInput<'a>>> {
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

/// The place that an NTH index names, or none for a null and for an index that no array has.
fn element_place(index: &Value) -> Result<Option<usize>> {
    if is_null(index) {
        return Ok(None);
    }
    integer(index).map(array_step::place_of).ok_or_else(|| {
        Anomaly::from_code(
            rtdb_lang::errors::FUNCTION_TYPE_MISMATCH,
            "NTH index must be integer",
        )
    })
}

/// The cast of one element, as the only one of its list.
fn cast_element(plan: &CastPlan, value: Value, ctx: &EvalContext<'_>) -> Result<Value> {
    let singleton = Value::list(vec![value]);
    let cast = plan.apply_value(&singleton, ctx)?;
    let Value::List(cast) = cast else {
        return Err(not_a_list());
    };
    cast.get(0).map(Cow::into_owned).ok_or_else(row_missing)
}

/// Charges the memory of `len` values.
fn reserve_values(len: usize, ctx: &EvalContext<'_>) -> Result<()> {
    ctx.allocation
        .reserve(rtdb_budget::allocation::checked_mul(
            len,
            std::mem::size_of::<Value>(),
        )?)
}

/// The first `len` elements of a list, without a copy where the list is taken whole or can be sliced.
fn list_prefix(list: ListValue, len: usize, ctx: &EvalContext<'_>) -> Result<Value> {
    if array_step::takes_all(len, list.len()) {
        return Ok(Value::List(list));
    }
    if let Some(list) = list.slice_packed(0, len) {
        return Ok(Value::List(list));
    }
    reserve_values(len, ctx)?;
    Ok(Value::list(list.iter().take(len).map(Cow::into_owned).collect()))
}

/// A list with nulls after its elements, up to `len`.
fn padded_list(value: Value, len: usize, ctx: &EvalContext<'_>) -> Result<Value> {
    reserve_values(len, ctx)?;
    let Value::List(list) = value else {
        return Err(not_a_list());
    };
    let mut items = list.into_values();
    items.resize(len, Value::Null);
    Ok(Value::list(items))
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
        let [array, rest @ ..] = args else {
            return None;
        };
        let trims = matches!(access, ArrayAccess::Trim | ArrayAccess::SqlTrim);
        if !array_step::reads_shape(trims, deferred_array(array)) {
            return None;
        }
        Some(
            mask.iter()
                .map(|row| {
                    ctx.check_cancelled()?;
                    self.array_row(access, array, rest, input, &RowMask::One(row), ctx)
                })
                .collect(),
        )
    }

    /// One row of an array call, whose further operands are `rest`.
    fn array_row(
        &mut self,
        access: ArrayAccess,
        array: &ProgramNode,
        rest: &[ProgramNode],
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        use ArrayAccess as A;
        match (access, rest) {
            (A::Trim | A::SqlTrim, [count]) => self.trimmed_row(access, array, count, input, row, ctx),
            (A::Cardinality, []) => Self::cardinality(self.prepare_array(array, input, row, ctx)?),
            (A::Element, [index]) => self.element_row(array, index, input, row, ctx),
            _ => self.array_dimension(access, array, rest, input, row, ctx),
        }
    }

    fn cardinality(array: Option<ArrayInput<'_>>) -> Result<Value> {
        match array {
            None => Ok(Value::Null),
            Some(array) => checked_length(array.len).map(Value::I32),
        }
    }

    fn array_dimension(
        &mut self,
        access: ArrayAccess,
        array: &ProgramNode,
        rest: &[ProgramNode],
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        use ArrayAccess as A;
        match (access, rest) {
            (A::Length | A::Lower | A::Upper, [dimension]) => {
                let (len, dimension) = self.bound_operands(array, dimension, input, row, ctx)?;
                array_bound_value(len, &dimension, access == A::Lower)
            }
            (A::SqlLower | A::SqlUpper, [dimension]) => {
                let (len, dimension) = self.bound_operands(array, dimension, input, row, ctx)?;
                sql_array_bound_value(len, &dimension, access == A::SqlLower)
            }
            _ => Err(invalid_arity()),
        }
    }

    fn trimmed_row(
        &mut self,
        trim: ArrayAccess,
        array: &ProgramNode,
        count: &ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        match self.prepare_trim(trim, array, count, input, row, ctx, true)? {
            Some(array) => {
                let len = array.len;
                self.materialize_array(array, len, input, row, ctx)
            }
            None => Ok(Value::Null),
        }
    }

    /// The length of an array, none for a null, and then the dimension that is asked for.
    fn bound_operands(
        &mut self,
        array: &ProgramNode,
        dimension: &ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<(Option<usize>, Value)> {
        let len = self.prepare_array(array, input, row, ctx)?.map(|array| array.len);
        Ok((len, self.array_operand(dimension, input, row, ctx)?))
    }

    fn element_row(
        &mut self,
        array: &ProgramNode,
        index: &ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let index = self.array_operand(index, input, row, ctx)?;
        let Some(place) = element_place(&index)? else {
            return Ok(Value::Null);
        };
        match self.prepare_array(array, input, row, ctx)? {
            Some(array) => self.array_element(array, place, input, row, ctx),
            None => Ok(Value::Null),
        }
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
            ProgramNode::Lowered(LoweredNode::List { items, .. }) => Ok(Some(ArrayInput {
                len: items.len(),
                contents: ArrayContents::Constructed(items),
            })),
            ProgramNode::Lowered(LoweredNode::Cast {
                input: source,
                plan,
            }) if list_cast(source, plan) => Ok(self
                .prepare_array(source, input, row, ctx)?
                .map(|source| ArrayInput {
                    len: source.len,
                    contents: ArrayContents::Cast {
                        source: Box::new(source),
                        plan,
                    },
                })),
            _ => self.prepare_array_value(node, input, row, ctx),
        }
    }

    fn prepare_array_value<'a>(
        &mut self,
        node: &'a ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<ArrayInput<'a>>> {
        match unwrap_run_const(node) {
            ProgramNode::Lowered(LoweredNode::Call { dispatch, args, result_type })
            | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, result_type }) => {
                self.prepare_call(node, (dispatch, args.as_slice(), result_type), input, row, ctx)
            }
            _ => list_operand(self.array_operand(node, input, row, ctx)?),
        }
    }

    /// The array that the call at `node` gives. A trim keeps the shape of its operand.
    fn prepare_call<'a>(
        &mut self,
        node: &'a ProgramNode,
        (dispatch, args, result_type): (&'a rtdb_lang::ComputeDispatch, &'a [ProgramNode], &'a LogicalType),
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<ArrayInput<'a>>> {
        if let Some(trim) = trim_access(dispatch) {
            let [array, count] = args else {
                return Err(invalid_arity());
            };
            return self.prepare_trim(trim, array, count, input, row, ctx, false);
        }
        if is_range_bins(dispatch) {
            // Keep the compact time-bin list until the array consumer asks for its contents.
            let bins = self.eval_call(dispatch, args, result_type, input, row, ctx)?
                .pop().ok_or_else(row_missing)?;
            return list_operand(bins);
        }
        list_operand(self.array_operand(node, input, row, ctx)?)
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
        let oversized = array.as_ref().is_some_and(|array| array_step::checks_trim_source(materialize, array.len));
        let count = if oversized {
            self.trim_count_before_overflow(count, input, row, ctx, length_overflow())?
        } else {
            self.array_operand(count, input, row, ctx)?
        };
        Self::trim_input(trim, array, count)
    }

    fn trim_input<'a>(trim: ArrayAccess, array: Option<ArrayInput<'a>>, count: Value) -> Result<Option<ArrayInput<'a>>> {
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
                self.null_count(branch, input, row, ctx, overflow)
            }
            ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Coalesce {
                items, ..
            })) => self.coalesced_count(items, input, row, ctx, overflow),
            _ => self.terminal_count(count, input, row, ctx, overflow),
        }
    }

    fn terminal_count(
        &mut self, count: &ProgramNode, input: EvalInput<'_>, row: &RowMask, ctx: &EvalContext<'_>, overflow: Anomaly,
    ) -> Result<Value> {
        if count.data_type().nullable() { self.null_count(count, input, row, ctx, overflow) } else { Err(overflow) }
    }

    /// A count that is not null needs the source, which overflows.
    fn null_count(
        &mut self,
        count: &ProgramNode,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
        overflow: Anomaly,
    ) -> Result<Value> {
        let value = self.array_operand(count, input, row, ctx)?;
        if is_null(&value) {
            Ok(Value::Null)
        } else {
            Err(overflow)
        }
    }

    fn coalesced_count(
        &mut self,
        items: &[ProgramNode],
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
        overflow: Anomaly,
    ) -> Result<Value> {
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

    fn construct_prefix(
        &mut self, items: &[ProgramNode], len: usize, input: EvalInput<'_>, row: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        reserve_values(len, ctx)?;
        let items = items
            .iter()
            .take(len)
            .map(|item| self.array_operand(item, input, row, ctx))
            .collect::<Result<Vec<_>>>()?;
        Ok(Value::list(items))
    }

    fn materialize_array(
        &mut self,
        array: ArrayInput<'_>,
        limit: usize,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        let len = array_step::taken_length(limit, array.len);
        checked_length(len)?;
        match array.contents {
            ArrayContents::Materialized(list) => list_prefix(list, len, ctx),
            ArrayContents::Constructed(items) => {
                self.construct_prefix(items, len, input, row, ctx)
            }
            ArrayContents::Cast { source, plan } => {
                let prefix = self.materialize_array(*source, len, input, row, ctx)?;
                plan.apply_value(&prefix, ctx)
            }
            ArrayContents::Trimmed(source) => {
                let source_len = source.len;
                let value = self.materialize_array(*source, len, input, row, ctx)?;
                Self::pad_prefix(value, len, source_len, ctx)
            }
        }
    }

    fn pad_prefix(value: Value, len: usize, source_len: usize, ctx: &EvalContext<'_>) -> Result<Value> {
        if array_step::is_padded(len, source_len) {
            padded_list(value, len, ctx)
        } else {
            Ok(value)
        }
    }

    fn array_element(
        &mut self,
        array: ArrayInput<'_>,
        index: usize,
        input: EvalInput<'_>,
        row: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        if !array_step::has_place(index, array.len) {
            return Ok(Value::Null);
        }
        self.element_at(array.contents, index, input, row, ctx)
    }

    fn materialized_item(items: &ListValue, index: usize) -> Value {
        items.get(index).map_or(Value::Null, Cow::into_owned)
    }

    fn constructed_item(
        &mut self, items: &[ProgramNode], index: usize, input: EvalInput<'_>, row: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        match items.get(index) {
            Some(item) => self.array_operand(item, input, row, ctx),
            None => Ok(Value::Null),
        }
    }

    fn element_at(
        &mut self, contents: ArrayContents<'_>, index: usize, input: EvalInput<'_>, row: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<Value> {
        match contents {
            ArrayContents::Constructed(items) => self.constructed_item(items, index, input, row, ctx),
            ArrayContents::Materialized(items) => Ok(Self::materialized_item(&items, index)),
            ArrayContents::Trimmed(source) => self.array_element(*source, index, input, row, ctx),
            ArrayContents::Cast { source, plan } => {
                let value = self.array_element(*source, index, input, row, ctx)?;
                cast_element(plan, value, ctx)
            }
        }
    }
}
