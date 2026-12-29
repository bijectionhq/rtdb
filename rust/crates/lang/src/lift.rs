//! Generic lifts from elementwise kernels to row and column forms returning [`ChargedColumn`]
//! (Pass I §3.2, M14, M15).
//!
//! Handles dictionary, run-end-encoded, union, and nested Arrow layouts uniformly through
//! `rtdb-columnar`'s execution reader and builder without per-function special cases.

use rtdb_columnar::ChargedColumn;
use {rtdb_value::error::Result, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use crate::context::EvalContext;
use crate::operand::{ColumnFn, Operand};
use crate::kernel_step;

pub(crate) fn check_row(row: usize, ctx: &EvalContext<'_>) -> Result<()> {
    if kernel_step::poll_due(row) {
        ctx.check_cancelled()?;
    }
    Ok(())
}

/// Generically lifts an elementwise [`RowFn`](crate::kernel::RowFn) into a batch [`ChargedColumn`] over `len` rows.
/// Checks cancellation periodically and charges the resulting Arrow array to `ctx.budget`.
pub fn lift_elementwise_column(
    func: impl Fn(&[Value], &EvalContext<'_>) -> Result<Value>,
    args: &[Operand<'_>],
    len: usize,
    result_type: &LogicalType,
    ctx: &EvalContext<'_>,
) -> Result<ChargedColumn> {
    ctx.check_cancelled()?;
    let cells = rtdb_budget::allocation::checked_add(len, args.len())?;
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(cells, size_of::<Value>())?)?;
    let values = kernel_step::lift_rows(
        args, len,
        |row| check_row(row, ctx),
        |arg, row| arg.read_row(row),
        |cells| func(cells, ctx),
    )?;
    let output_type = match kernel_step::lift_type(result_type, matches!(result_type, LogicalType::Nothing)) {
        Some(ty) => ty.clone(),
        None => LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>()),
    };
    let column = rtdb_columnar::build_funded_column(&output_type, &values, ctx.budget)?;
    ChargedColumn::from_funded(column, ctx.budget)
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
            kernel_step::constant_cell(v, v.is_null(), matches!(v, Value::Undefined))
                .map_or(Operand::Null, Operand::Constant)
        })
        .collect();
    let charged = func(&operands, 1, result_type, ctx)?;
    let field = rtdb_columnar::to_field("result", result_type)?;
    rtdb_columnar::read_execution_value_as(result_type, &field, charged.array().as_ref(), 0)
}
