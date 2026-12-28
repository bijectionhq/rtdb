use std::sync::Arc;

use arrow_array::{Array, NullArray};
use arrow_schema::Field;
use rtdb_columnar::ChargedColumn;
use {rtdb_value::error::Result, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use crate::context::EvalContext;
use crate::kernel_step::{Call, Request, Source};
use crate::text_kernel::TextFn;

/// The single batch operand shape shared across lifts, casts, and `rtdb-eval` (Pass I §3.2, I06-35).
#[derive(Clone, Copy)]
pub enum Operand<'a> {
    Column {
        array: &'a dyn Array,
        field: &'a Field,
        logical: Option<&'a LogicalType>,
    },
    Constant(&'a Value),
    Null,
}

impl<'a> Operand<'a> {
    /// Reads the value at `row`, returning `Value::Null` for [`Operand::Null`].
    pub fn read_row(&self, row: usize) -> Result<Value> {
        match self {
            Self::Null => Ok(Value::Null),
            Self::Constant(value) => Ok((*value).clone()),
            Self::Column { array, field, logical } => match logical {
                Some(ty) => rtdb_columnar::read_execution_value_as(ty, field, *array, row),
                None => rtdb_columnar::read_execution_value(field, *array, row),
            },
        }
    }
}

/// Pure row-level function pointer taking slice of [`Value`] arguments and borrowed [`EvalContext`].
pub type RowFn = fn(&[Value], &EvalContext<'_>) -> Result<Value>;

/// A [`RowFn`] that also takes the type of its result.
pub type TypedFn = fn(&[Value], &LogicalType, &EvalContext<'_>) -> Result<Value>;

/// Batch column-level function pointer taking [`Operand`]s, row count, output logical type, and
/// [`EvalContext`], returning a [`ChargedColumn`] so built columns cannot escape uncharged.
pub type ColumnFn = fn(&[Operand<'_>], usize, &LogicalType, &EvalContext<'_>) -> Result<ChargedColumn>;

/// Each overload carries the implementation selected by the kernel dispatch rules.
pub type Kernel = Source<RowFn, TypedFn, ColumnFn, TextFn>;

impl Kernel {
    /// Evaluates this kernel on a single row of [`Value`]s (used for bind-time folding and single-row execution).
    pub fn eval_row(self, args: &[Value], result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
        match self.call(Request::One) {
            Call::Scalar(f) => f(args, ctx),
            Call::Typed(f) => f(args, result_type, ctx),
            Call::Text(text) => text.eval_row(args),
            Call::Batch(batch) => crate::lift::eval_column_as_row(batch, args, result_type, ctx),
        }
    }

    /// Evaluates this kernel over a batch of `len` rows, returning a [`ChargedColumn`].
    pub fn eval_column(
        self,
        args: &[Operand<'_>],
        len: usize,
        result_type: &LogicalType,
        ctx: &EvalContext<'_>,
    ) -> Result<ChargedColumn> {
        let output = match self.call(Request::Column) {
            Call::Scalar(f) => return crate::lift::lift_elementwise_column(f, args, len, result_type, ctx),
            Call::Typed(f) => return crate::lift::lift_elementwise_column(|args, ctx| f(args, result_type, ctx), args, len, result_type, ctx),
            Call::Batch(batch) => batch(args, len, result_type, ctx)?,
            Call::Text(text) => text.eval_column(args, len, result_type, ctx)?,
        };
        let nulls = (*result_type == LogicalType::Null).then(|| output.array().logical_null_count());
        if let Some(rows) = crate::kernel_step::null_array_len(output.len(), nulls) {
            return Ok(ChargedColumn::shared(Arc::new(NullArray::new(rows))));
        }
        Ok(output)
    }
}
