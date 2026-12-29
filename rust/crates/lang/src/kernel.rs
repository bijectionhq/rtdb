//! Call policy and kernel capabilities are part of overload selection.
//! Only evaluators carry the function pointers.
#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub use crate::operand::{ColumnFn, Operand, RowFn, TypedFn};

#[cfg(not(feature = "eval"))]
#[derive(Clone, Copy)]
pub struct Signature;

#[cfg(not(feature = "eval"))]
pub(crate) type RowFn = Signature;
#[cfg(not(feature = "eval"))]
pub(crate) type TypedFn = Signature;
#[cfg(not(feature = "eval"))]
pub(crate) type ColumnFn = Signature;
#[cfg(not(feature = "eval"))]
pub(crate) type TextTransform = Signature;
#[cfg(feature = "eval")]
#[derive(Clone, Copy)]
pub enum TextFn {
    /// Gives a text of at most three characters for each character of its input.
    Text(fn(&str) -> String),
    Count(fn(&str) -> usize),
}

#[cfg(feature = "eval")]
pub(crate) type TextTransform = TextFn;

/// Each overload carries the implementation selected by the kernel dispatch rules.
pub type Kernel = crate::kernel_step::Source<RowFn, TypedFn, ColumnFn, TextTransform>;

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
