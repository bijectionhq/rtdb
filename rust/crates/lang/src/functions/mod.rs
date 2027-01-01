//! Built-in callable families (one module per family, Pass I §3.2).

// Keep a single list of overloads in both builds. A catalog records the kernel shape
// (including totality for text), and an evaluator supplies the corresponding callbacks.
#[cfg(feature = "eval")]
macro_rules! callback { ($body:expr) => { $body }; }
#[cfg(not(feature = "eval"))]
macro_rules! callback { ($body:expr) => { $crate::kernel::Signature }; }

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

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::{LogicalType, ScalarType}};

use crate::catalog::{
    FunctionCatalog, FunctionCatalogBuilder, FunctionDef, Nameable, Params, ResultRule, TableFnDef, TableFnId, TypePattern, WindowDef,
};

fn compute(id: crate::catalog::ScalarId, names: Nameable, overloads: Vec<crate::catalog::ComputeOverload>) -> FunctionDef {
    FunctionDef { id, names, body: crate::catalog::Body::Compute(overloads) }
}

fn overload(
    params: Params, result: ResultRule, kernel: crate::kernel::Kernel, volatility: crate::volatility::Volatility,
) -> crate::catalog::ComputeOverload {
    crate::catalog::ComputeOverload { params, result, kernel, volatility }
}

fn single(
    id: crate::catalog::ScalarId, names: Nameable, params: Params, result: ResultRule,
    kernel: crate::kernel::Kernel, volatility: crate::volatility::Volatility,
) -> FunctionDef {
    compute(id, names, vec![overload(params, result, kernel, volatility)])
}

impl FunctionCatalogBuilder {
    pub fn with_builtins() -> Self {
        Self::from_builtins(builtin_scalars(), crate::aggregate::builtin_aggregates(), builtin_windows(), builtin_table_fns())
    }
}

impl FunctionCatalog {
    /// Builds the catalog containing all built-in RTDB callables (used directly in crate tests).
    #[allow(clippy::expect_used, reason = "The built-in names are fixed in this crate, and a clash must stop the start.")]
    pub fn builtins() -> Self {
        FunctionCatalogBuilder::with_builtins()
            .build()
            .expect("built-in RTDB function catalog has no name clashes")
    }

    /// Returns a process-wide immutable reference to the built-in RTDB function catalog.
    pub fn shared_builtins() -> &'static Self {
        static BUILTINS: std::sync::OnceLock<FunctionCatalog> = std::sync::OnceLock::new();
        BUILTINS.get_or_init(Self::builtins)
    }
}

/// The type of operand `index` of a call.
fn operand(args: &[LogicalType], index: usize) -> Result<&LogicalType> {
    crate::kernel_step::argument(args, index)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_FUNCTION_ARITY, "The call has too few arguments"))
}

/// A length or a place as an INTEGER, refused where it is past one.
#[cfg(feature = "eval")]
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
    use crate::call_id::window_signatures;
    window_signatures().into_iter().map(|(id, name, signature)| {
        let params = window_params(signature);
        let result = crate::call_id::window_result(signature,
            ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
            ResultRule::Fixed(LogicalType::Scalar(ScalarType::F64)),
            ResultRule::Derived(|args| Ok(operand(args, 0)?.clone().maybe())));
        WindowDef { id, names: Nameable::named(name), params, result }
    }).collect()
}

#[cfg(test)]
#[test]
fn window_names_select_their_arity_and_result() {
    use crate::WindowId;
    let windows = builtin_windows();
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let integer = LogicalType::Scalar(ScalarType::I64);
    let fraction = LogicalType::Scalar(ScalarType::F64);
    for (name, id, first, last, expected) in [
        ("row_number", WindowId::RowNumber, 0, 0, integer.clone()),
        ("rank", WindowId::Rank, 0, 0, integer.clone()),
        ("dense_rank", WindowId::DenseRank, 0, 0, integer.clone()),
        ("percent_rank", WindowId::PercentRank, 0, 0, fraction.clone()),
        ("cume_dist", WindowId::CumeDist, 0, 0, fraction),
        ("ntile", WindowId::Ntile, 1, 1, integer.clone()),
        ("lag", WindowId::Lag, 1, 3, text.clone().maybe()),
        ("lead", WindowId::Lead, 1, 3, text.clone().maybe()),
        ("first_value", WindowId::FirstValue, 1, 1, text.clone().maybe()),
        ("last_value", WindowId::LastValue, 1, 1, text.clone().maybe()),
        ("nth_value", WindowId::NthValue, 2, 2, text.clone().maybe()),
    ] {
        let entry = windows.iter().find(|entry| entry.names.canonical() == Some(name)).unwrap();
        assert_eq!(entry.id, id);
        for n in 0..=4 {
            assert_eq!(entry.params.matches_arity(n), (first..=last).contains(&n), "{name}({n})");
        }
        let args = if id == WindowId::Ntile { vec![integer.clone()] } else { vec![text.clone(), integer.clone(), text.clone()] };
        assert!(entry.params.matches(&args[..last]));
        assert_eq!(entry.result.derive(&args[..last]), Ok(expected));
    }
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

fn window_params(signature: crate::call_id::WindowSignature) -> Params {
    use crate::call_id::WindowSignature as S;
    match signature {
        S::NullaryInteger | S::NullaryFraction => Params::fixed([]),
        S::IntegerToInteger => Params::fixed([TypePattern::Int]),
        S::OffsetValue => Params::Optional { min: 1, max: 3, pattern: TypePattern::Any },
        S::SingleValue => Params::fixed([TypePattern::Any]),
        S::IndexedValue => Params::fixed([TypePattern::Any, TypePattern::Int]),
    }
}
