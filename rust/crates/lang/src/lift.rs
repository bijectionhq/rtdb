//! Generic lifts from elementwise kernels to row and column forms returning [`ChargedColumn`]
//! (Pass I §3.2, M14, M15).
//!
//! Handles dictionary, run-end-encoded, union, and nested Arrow layouts uniformly through
//! `rtdb-columnar`'s execution reader and builder without per-function special cases.

use std::sync::Arc;

use rtdb_columnar::ChargedColumn;
use rtdb_value::{error::Result, logical::LogicalType, value::Value};

use crate::context::EvalContext;
use crate::kernel::{ColumnFn, Operand, RowFn};

/// Generically lifts an elementwise [`RowFn`] into a batch [`ChargedColumn`] over `len` rows.
/// Checks cancellation periodically and charges the resulting Arrow array to `ctx.budget`.
pub fn lift_elementwise_column(
    func: RowFn,
    args: &[Operand<'_>],
    len: usize,
    result_type: &LogicalType,
    ctx: &EvalContext<'_>,
) -> Result<ChargedColumn> {
    ctx.check_cancelled()?;
    let cells = rtdb_budget::allocation::checked_add(len, args.len())?;
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(cells, size_of::<Value>())?)?;
    let mut values = Vec::with_capacity(len);
    let mut row_args = Vec::with_capacity(args.len());
    for row in 0..len {
        if row & 0x3ff == 0 {
            ctx.check_cancelled()?;
        }
        row_args.clear();
        for arg in args {
            row_args.push(arg.read_row(row)?);
        }
        values.push(func(&row_args, ctx)?);
    }
    let output_type = if matches!(result_type, LogicalType::Nothing) {
        LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>())
    } else {
        result_type.clone()
    };
    let column = rtdb_columnar::build_funded_column(&output_type, &values, ctx.budget)?;
    Ok(ChargedColumn::shared(Arc::clone(column.array())))
}

/// Evaluates a structural [`ColumnFn`] on one row by presenting constant 1-row [`Operand`]s.
pub fn eval_column_as_row(
    func: ColumnFn,
    args: &[Value],
    result_type: &LogicalType,
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    let operands: Vec<Operand<'_>> = args
        .iter()
        .map(|v| {
            if matches!(v, Value::Null | Value::Undefined) {
                Operand::Null
            } else {
                Operand::Constant(v)
            }
        })
        .collect();
    let charged = func(&operands, 1, result_type, ctx)?;
    let field = rtdb_columnar::to_field("result", result_type)?;
    rtdb_columnar::read_execution_value_as(result_type, &field, charged.array().as_ref(), 0)
}

/// Lifts a unary fallible function over [`Operand`] into a [`ChargedColumn`].
pub fn lift_unary<F>(
    operand: Operand<'_>,
    len: usize,
    result_type: &LogicalType,
    ctx: &EvalContext<'_>,
    mut f: F,
) -> Result<ChargedColumn>
where
    F: FnMut(&Value, &EvalContext<'_>) -> Result<Value>,
{
    ctx.check_cancelled()?;
    let mut out = Vec::with_capacity(len);
    for row in 0..len {
        if row & 0x3ff == 0 {
            ctx.check_cancelled()?;
        }
        let val = operand.read_row(row)?;
        out.push(f(&val, ctx)?);
    }
    let array = rtdb_columnar::build_array(result_type, &out)?;
    ChargedColumn::built(array, ctx.budget)
}
