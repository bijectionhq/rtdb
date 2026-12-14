//! Kernel representation and single batch operand shape (`Operand`) (Pass I §3.2, D1, M15, I06-35).
//!
//! Every compute overload has exactly one [`Kernel`]:
//! - [`Kernel::Elementwise`]: lifted generically into both row and column forms.
//! - [`Kernel::Column`]: an Arrow batch kernel with an optional scalar implementation.
//! - [`Kernel::Row`]: Value-level-only function that lowers to `RowOnly` in `rtdb-eval::Program`.

use std::sync::Arc;

use arrow_array::{Array, NullArray};
use arrow_schema::Field;
use rtdb_columnar::ChargedColumn;
use rtdb_value::{error::Result, logical::LogicalType, value::Value};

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

    pub fn is_null_constant(&self) -> bool {
        match self {
            Self::Null => true,
            Self::Constant(v) => matches!(v, Value::Null | Value::Undefined),
            Self::Column { array, .. } => array.len() == array.null_count(),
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
    /// Stop at the first null argument on each row.
    UntilNull,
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
    Cardinality,
    Length,
    Lower,
    Upper,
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

/// Batch column-level function pointer taking [`Operand`]s, row count, output logical type, and
/// [`EvalContext`], returning a [`ChargedColumn`] so built columns cannot escape uncharged.
pub type ColumnFn = fn(&[Operand<'_>], usize, &LogicalType, &EvalContext<'_>) -> Result<ChargedColumn>;

/// Exactly one kernel source per compute overload (Pass I D1).
#[derive(Clone, Copy)]
pub enum Kernel {
    /// Scalar elementwise kernel lifted generically into both row and column forms.
    Elementwise(RowFn),
    /// Arrow batch kernel. Structural kernels also use the batch function for a single row.
    Column { batch: ColumnFn, row: Option<RowFn> },
    /// Row-only Value kernel; lowers to `RowOnly` in `rtdb-eval::Program`.
    Row(RowFn),
}

impl std::fmt::Debug for Kernel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Elementwise(_) => f.write_str("Kernel::Elementwise"),
            Self::Column { .. } => f.write_str("Kernel::Column"),
            Self::Row(_) => f.write_str("Kernel::Row"),
        }
    }
}

impl Kernel {
    pub const fn column(batch: ColumnFn, row: RowFn) -> Self {
        Self::Column { batch, row: Some(row) }
    }

    /// Whether this kernel lowers to a batch `Lowered` node (`Elementwise` or `Column`) vs `RowOnly`.
    pub const fn is_lowered(self) -> bool {
        matches!(self, Self::Elementwise(_) | Self::Column { .. })
    }

    /// Evaluates this kernel on a single row of [`Value`]s (used for bind-time folding and single-row execution).
    pub fn eval_row(self, args: &[Value], result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
        match self {
            Self::Elementwise(f) | Self::Row(f) => f(args, ctx),
            Self::Column { row: Some(f), .. } => f(args, ctx),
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
        match self {
            Self::Elementwise(f) | Self::Row(f) => {
                crate::lift::lift_elementwise_column(f, args, len, result_type, ctx)
            }
            Self::Column { batch, .. } => {
                let output = batch(args, len, result_type, ctx)?;
                if *result_type == LogicalType::Null && output.array().logical_null_count() == output.len() {
                    return Ok(ChargedColumn::shared(Arc::new(NullArray::new(output.len()))));
                }
                Ok(output)
            }
        }
    }
}

/// Row-form callable lifted from a [`Kernel`].
#[derive(Clone, Copy)]
pub struct RowForm {
    kernel: Kernel,
}

impl RowForm {
    pub const fn new(kernel: Kernel) -> Self {
        Self { kernel }
    }

    pub fn call(&self, args: &[Value], result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
        self.kernel.eval_row(args, result_type, ctx)
    }
}

/// Column-form callable lifted from a [`Kernel`].
#[derive(Clone, Copy)]
pub struct ColumnForm {
    kernel: Kernel,
}

impl ColumnForm {
    pub const fn new(kernel: Kernel) -> Self {
        Self { kernel }
    }

    pub fn call(
        &self,
        args: &[Operand<'_>],
        len: usize,
        result_type: &LogicalType,
        ctx: &EvalContext<'_>,
    ) -> Result<ChargedColumn> {
        self.kernel.eval_column(args, len, result_type, ctx)
    }
}
