//! Built-in callable families (one module per family, Pass I §3.2).

pub mod arithmetic;
pub mod bitwise;
pub mod collection;
pub mod comparison;
pub mod period;
pub mod search;
pub mod session_info;
pub mod spatial;
pub mod string;
pub mod temporal;
pub mod volatile_effects;

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
};

use crate::catalog::{
    FunctionDef, Nameable, Params, ResultRule, TableFnDef, TableFnId, TypePattern, WindowDef,
    WindowId,
};

/// The type of operand `index` of a call.
fn operand(args: &[LogicalType], index: usize) -> Result<&LogicalType> {
    crate::kernel_step::argument(args, index)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_FUNCTION_ARITY, "The call has too few arguments"))
}

/// A length or a place as an INTEGER, refused where it is past one.
pub(crate) fn count(length: usize) -> Result<i32> {
    crate::kernel_step::integer_count(length).ok_or_else(crate::errors::overflow)
}

/// Returns all built-in scalar callable definitions assembled into [`crate::FunctionCatalog`].
pub fn builtin_scalars() -> Vec<FunctionDef> {
    let mut defs = Vec::new();
    defs.extend(arithmetic::defs());
    defs.extend(comparison::defs());
    defs.extend(bitwise::defs());
    defs.extend(string::defs());
    defs.extend(temporal::defs());
    defs.extend(period::defs());
    defs.extend(collection::defs());
    defs.extend(session_info::defs());
    defs.extend(search::defs());
    defs.extend(spatial::defs());
    defs.extend(volatile_effects::defs());
    defs
}

/// Returns all built-in window-only callable definitions.
pub fn builtin_windows() -> Vec<WindowDef> {
    vec![
        WindowDef {
            id: WindowId::RowNumber,
            names: Nameable::named("row_number"),
            params: Params::fixed([]),
            result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
        },
        WindowDef {
            id: WindowId::Rank,
            names: Nameable::named("rank"),
            params: Params::fixed([]),
            result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
        },
        WindowDef {
            id: WindowId::DenseRank,
            names: Nameable::named("dense_rank"),
            params: Params::fixed([]),
            result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
        },
        WindowDef {
            id: WindowId::PercentRank,
            names: Nameable::named("percent_rank"),
            params: Params::fixed([]),
            result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::F64)),
        },
        WindowDef {
            id: WindowId::CumeDist,
            names: Nameable::named("cume_dist"),
            params: Params::fixed([]),
            result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::F64)),
        },
        WindowDef {
            id: WindowId::Ntile,
            names: Nameable::named("ntile"),
            params: Params::fixed([TypePattern::Int]),
            result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
        },
        WindowDef {
            id: WindowId::Lag,
            names: Nameable::named("lag"),
            params: Params::Optional { min: 1, max: 3, pattern: TypePattern::Any },
            result: ResultRule::Derived(|args| Ok(operand(args, 0)?.clone().maybe())),
        },
        WindowDef {
            id: WindowId::Lead,
            names: Nameable::named("lead"),
            params: Params::Optional { min: 1, max: 3, pattern: TypePattern::Any },
            result: ResultRule::Derived(|args| Ok(operand(args, 0)?.clone().maybe())),
        },
        WindowDef {
            id: WindowId::FirstValue,
            names: Nameable::named("first_value"),
            params: Params::fixed([TypePattern::Any]),
            result: ResultRule::Derived(|args| Ok(operand(args, 0)?.clone().maybe())),
        },
        WindowDef {
            id: WindowId::LastValue,
            names: Nameable::named("last_value"),
            params: Params::fixed([TypePattern::Any]),
            result: ResultRule::Derived(|args| Ok(operand(args, 0)?.clone().maybe())),
        },
        WindowDef {
            id: WindowId::NthValue,
            names: Nameable::named("nth_value"),
            params: Params::fixed([TypePattern::Any, TypePattern::Int]),
            result: ResultRule::Derived(|args| Ok(operand(args, 0)?.clone().maybe())),
        },
    ]
}

/// Returns all built-in table-valued function definitions (`range`, `generate_series`, `unnest`).
pub fn builtin_table_fns() -> Vec<TableFnDef> {
    vec![
        TableFnDef {
            id: TableFnId::Range,
            names: Nameable::named("range"),
            params: Params::Variadic { min: 1, pattern: TypePattern::Any },
        },
        TableFnDef {
            id: TableFnId::GenerateSeries,
            names: Nameable::named("generate_series"),
            params: Params::Variadic { min: 2, pattern: TypePattern::Any },
        },
        TableFnDef {
            id: TableFnId::Unnest,
            names: Nameable::named("unnest"),
            params: Params::fixed([TypePattern::List]),
        },
    ]
}
