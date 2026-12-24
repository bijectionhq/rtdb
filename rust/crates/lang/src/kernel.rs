//! Kernel representation and single batch operand shape (`Operand`) (Pass I §3.2, D1, M15, I06-35).
//!
//! Every compute overload has exactly one [`Kernel`]:
//! - [`Kernel::Elementwise`]: lifted generically into both row and column forms.
//! - [`Kernel::Typed`]: like `Elementwise`, for a function whose value depends on the type that the overload gives it.
//! - [`Kernel::Column`]: an Arrow batch kernel with an optional scalar implementation.
//! - [`Kernel::Text`]: a function of one text that cannot fail, with both forms made from it.
//! - [`Kernel::Row`]: Value-level-only function that lowers to `RowOnly` in `rtdb-eval::Program`.

use std::sync::Arc;

use arrow_array::{Array, NullArray};
use arrow_schema::Field;
use rtdb_columnar::ChargedColumn;
use rtdb_value::{error::Result, logical::LogicalType, value::Value};

use crate::context::EvalContext;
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

/// How an overload demands its arguments before invoking its kernel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ArgumentOrder {
    #[default]
    Eager,
    /// Argument 1 is needed only for finite numeric values of argument 0.
    FiniteFirst,
    /// Argument 0 is needed only for present values of argument 1.
    PresentSecond,
    /// Evaluate the stride and optional origin before demanding the source.
    IntervalOriginSource,
    /// A cast of a non-nullable input can be deferred until the other argument is present.
    DeferNonNullCast,
}

/// What must still be evaluated when a literal already determines a null result.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LiteralNull {
    #[default]
    Kernel,
    SkipAll,
    SelectBeforeFirst,
    SelectBeforePrefix(usize),
    SelectAll,
}

/// Operations that inspect syntax, static type, or a cell before ordinary argument evaluation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OperandAccess {
    #[default]
    Values,
    AlwaysNull,
    NumericType,
    NullEquality,
    NullOrdering { first: bool },
    NullIf,
    RegexPatternFirst,
    ParameterEntityId,
    PatchFields,
    Array(ArrayAccess),
}

/// A list operation that may need the shape without evaluating its elements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArrayAccess {
    Trim,
    /// The trim of SQL, which refuses a negative count.
    SqlTrim,
    Cardinality,
    Length,
    Lower,
    Upper,
    /// The bounds of SQL, which an empty array has not.
    SqlLower,
    SqlUpper,
    Element,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EvaluationPolicy {
    pub order: ArgumentOrder,
    pub literal_null: LiteralNull,
    pub access: OperandAccess,
}

/// Pure row-level function pointer taking slice of [`Value`] arguments and borrowed [`EvalContext`].
pub type RowFn = fn(&[Value], &EvalContext<'_>) -> Result<Value>;

/// A [`RowFn`] that also takes the type of its result.
pub type TypedFn = fn(&[Value], &LogicalType, &EvalContext<'_>) -> Result<Value>;

/// Batch column-level function pointer taking [`Operand`]s, row count, output logical type, and
/// [`EvalContext`], returning a [`ChargedColumn`] so built columns cannot escape uncharged.
pub type ColumnFn = fn(&[Operand<'_>], usize, &LogicalType, &EvalContext<'_>) -> Result<ChargedColumn>;

/// Exactly one kernel source per compute overload (Pass I D1).
#[derive(Clone, Copy)]
pub enum Kernel {
    /// Scalar elementwise kernel lifted generically into both row and column forms.
    Elementwise(RowFn),
    /// Scalar kernel that gives a value of the type it is told, lifted like `Elementwise`.
    Typed(TypedFn),
    /// Arrow batch kernel. Structural kernels also use the batch function for a single row.
    Column { batch: ColumnFn, row: Option<RowFn> },
    /// A function of one text that has a value for every text.
    Text(TextFn),
    /// Row-only Value kernel; lowers to `RowOnly` in `rtdb-eval::Program`.
    Row(RowFn),
}

impl std::fmt::Debug for Kernel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Elementwise(_) => f.write_str("Kernel::Elementwise"),
            Self::Typed(_) => f.write_str("Kernel::Typed"),
            Self::Column { .. } => f.write_str("Kernel::Column"),
            Self::Text(_) => f.write_str("Kernel::Text"),
            Self::Row(_) => f.write_str("Kernel::Row"),
        }
    }
}

impl Kernel {
    pub const fn column(batch: ColumnFn, row: RowFn) -> Self {
        Self::Column { batch, row: Some(row) }
    }

    /// Whether this kernel lowers to a batch `Lowered` node (every kernel but `Row`) vs `RowOnly`.
    pub const fn is_lowered(self) -> bool {
        matches!(self, Self::Elementwise(_) | Self::Typed(_) | Self::Column { .. } | Self::Text(_))
    }

    /// Whether this kernel has a form of its own for a whole column.
    pub const fn is_columnar(self) -> bool { matches!(self, Self::Column { .. } | Self::Text(_)) }

    /// Whether this kernel has a value for every argument that its overload admits. The type of its function says so.
    pub const fn is_total(self) -> bool { matches!(self, Self::Text(_)) }

    /// Evaluates this kernel on a single row of [`Value`]s (used for bind-time folding and single-row execution).
    pub fn eval_row(self, args: &[Value], result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
        match self {
            Self::Elementwise(f) | Self::Row(f) => f(args, ctx),
            Self::Typed(f) => f(args, result_type, ctx),
            Self::Column { row: Some(f), .. } => f(args, ctx),
            Self::Text(text) => text.eval_row(args),
            Self::Column { batch, row: None } => crate::lift::eval_column_as_row(batch, args, result_type, ctx),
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
        let output = match self {
            Self::Elementwise(f) | Self::Row(f) => return crate::lift::lift_elementwise_column(f, args, len, result_type, ctx),
            Self::Typed(f) => return crate::lift::lift_elementwise_column(|args, ctx| f(args, result_type, ctx), args, len, result_type, ctx),
            Self::Column { batch, .. } => batch(args, len, result_type, ctx)?,
            Self::Text(text) => text.eval_column(args, len, result_type, ctx)?,
        };
        if *result_type == LogicalType::Null && output.array().logical_null_count() == output.len() {
            return Ok(ChargedColumn::shared(Arc::new(NullArray::new(output.len()))));
        }
        Ok(output)
    }
}
