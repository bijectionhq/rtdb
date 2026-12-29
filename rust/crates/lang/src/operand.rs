//! Values and callback signatures shared by kernels and their lifts.

use arrow_array::Array;
use arrow_schema::Field;
use rtdb_columnar::ChargedColumn;
use rtdb_storage_encoding::{logical::LogicalType, value::Value};
use rtdb_value::error::Result;

use crate::context::EvalContext;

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
