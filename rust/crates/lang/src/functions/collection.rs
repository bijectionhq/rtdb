//! Collection, struct, keyword, URI, and patch scalar callables (Pass I §3.2).

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub use execution::{array_bound_value, sql_array_bound_value, trim_array_length, sql_trim_array_length};
#[cfg(feature = "eval")]
use execution::{
    eval_nth, eval_get_field, eval_set, eval_cardinality, eval_array_length, eval_array_lower,
    eval_sql_array_upper, eval_sql_array_lower, eval_trim_array, eval_sql_trim_array, eval_coalesce,
    eval_nullif, eval_keyword, eval_local_name, eval_namespace, eval_uri_scheme, eval_uri_user_info,
    eval_uri_host, eval_uri_port, eval_uri_path, eval_uri_query, eval_uri_fragment, eval_patch,
    eval_entity_sort_key,
};
use crate::collection_step;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use rtdb_value::error::{Anomaly, Result};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::{Kernel, RowFn};
use crate::volatility::Volatility;

fn col_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn unwrap_maybe(ty: &LogicalType) -> &LogicalType {
    match ty {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    }
}

fn classify_nth_source(ty: &LogicalType) -> collection_step::NthSourceTag<&LogicalType> {
    match ty {
        LogicalType::Null => collection_step::NthSourceTag::Null,
        LogicalType::Nothing => collection_step::NthSourceTag::Nothing,
        other => match unwrap_maybe(other) {
            LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::FixedSizeList(_), element } => {
                collection_step::NthSourceTag::FixedSizeList(element.as_ref())
            }
            LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element } => {
                collection_step::NthSourceTag::List(element.as_ref())
            }
            _ => collection_step::NthSourceTag::Other,
        },
    }
}

fn classify_nth_index(ty: &LogicalType) -> collection_step::NthIndexTag {
    match ty {
        LogicalType::Null => collection_step::NthIndexTag::Null,
        LogicalType::Nothing => collection_step::NthIndexTag::Nothing,
        other => match unwrap_maybe(other) {
            LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => {
                collection_step::NthIndexTag::SignedInt
            }
            _ => collection_step::NthIndexTag::Other,
        },
    }
}

fn nth_type(args: &[LogicalType]) -> Result<LogicalType> {
    let (source, index) = (super::operand(args, 0)?, super::operand(args, 1)?);
    let src_tag = classify_nth_source(source);
    let idx_tag = classify_nth_index(index);
    match collection_step::nth_type_decision(src_tag, idx_tag) {
        collection_step::NthTypeDecision::ReturnNull => Ok(LogicalType::Null),
        collection_step::NthTypeDecision::ReturnNothing => Ok(LogicalType::Nothing),
        collection_step::NthTypeDecision::RejectNonIntIndex => {
            Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "NTH index must be a signed integer"))
        }
        collection_step::NthTypeDecision::RejectFixedSizeList => {
            Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "NTH does not accept fixed-size lists"))
        }
        collection_step::NthTypeDecision::ReturnElementMaybe(element) => Ok(element.clone().maybe()),
    }
}

fn utf8_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8))
}

fn i32_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32))
}

fn uri_def(id: ScalarId, name: &'static str, base: ScalarType, func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::named(name),
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Uri]),
            result: ResultRule::FixedNullable(LogicalType::Scalar(base).maybe()),
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

/// Null for an empty array, so nullable whatever the arguments are.
fn sql_bound_type() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32).maybe())
}

fn array_bound_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::List, TypePattern::Exact(ScalarType::I64)]),
            result,
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn trim_array_def(id: ScalarId, names: Nameable, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::List, TypePattern::Int]),
            result: ResultRule::SameAsArg(0),
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn nullif_result_type(args: &[LogicalType]) -> Result<LogicalType> {
    let (left, right) = (super::operand(args, 0)?, super::operand(args, 1)?);
    crate::validate_equality_types(left, right)?;
    match collection_step::nullif_type_rule(*left == LogicalType::Null) {
        collection_step::NullifTypeRule::ReturnNull => Ok(LogicalType::Null),
        collection_step::NullifTypeRule::ReturnLeftMaybe => Ok(left.clone().maybe()),
    }
}

fn set_result_type(args: &[LogicalType]) -> Result<LogicalType> {
    let elem = match collection_step::set_element_rule(args.len()) {
        collection_step::SetElementRule::EmptyNothing => LogicalType::Nothing,
        collection_step::SetElementRule::JoinArgs => LogicalType::join_all(args),
    };
    Ok(LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::Set, element: Box::new(elem) })
}

fn series_nth_result_type(args: &[LogicalType]) -> Result<LogicalType> {
    let (index, series) = args.split_last().ok_or_else(|| col_err("NTH expects 2 arguments"))?;
    nth_type(&[crate::series::result_type(series)?, index.clone()])
}

fn collection_access_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Nth,
            names: Nameable::named("nth"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(nth_type),
                kernel: Kernel::Elementwise(callback!(eval_nth)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::GetField,
            names: Nameable::named("get_field"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Text]),
                result: ResultRule::Fixed(LogicalType::Null),
                kernel: Kernel::Elementwise(callback!(eval_get_field)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Cardinality,
            names: Nameable::named("cardinality"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::List]),
                result: i32_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_cardinality)),
                volatility: Volatility::Immutable,
            }]),
        },
        array_bound_def(ScalarId::ArrayLength, Nameable::named("array_length"), i32_nullable(), callback!(eval_array_length)),
        array_bound_def(ScalarId::ArrayLower, Nameable::named("array_lower"), i32_nullable(), callback!(eval_array_lower)),
        array_bound_def(ScalarId::ArrayUpper, Nameable::named("array_upper"), i32_nullable(), callback!(eval_array_length)),
        array_bound_def(ScalarId::SqlArrayLength, Nameable::SyntaxOnly, sql_bound_type(), callback!(eval_sql_array_upper)),
        array_bound_def(ScalarId::SqlArrayLower, Nameable::SyntaxOnly, sql_bound_type(), callback!(eval_sql_array_lower)),
        array_bound_def(ScalarId::SqlArrayUpper, Nameable::SyntaxOnly, sql_bound_type(), callback!(eval_sql_array_upper)),
        trim_array_def(ScalarId::TrimArray, Nameable::named("trim_array"), callback!(eval_trim_array)),
        trim_array_def(ScalarId::SqlTrimArray, Nameable::SyntaxOnly, callback!(eval_sql_trim_array)),
        FunctionDef {
            id: ScalarId::Coalesce,
            names: Nameable::named("coalesce"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| Ok(crate::types::coalesce_type(args.iter().cloned()))),
                kernel: Kernel::Elementwise(callback!(eval_coalesce)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Nullif,
            names: Nameable::named("nullif"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(nullif_result_type),
                kernel: Kernel::Elementwise(callback!(eval_nullif)),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

fn keyword_and_uri_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Keyword,
            names: Nameable::named("keyword"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Keyword)),
                    kernel: Kernel::Elementwise(callback!(eval_keyword)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Text]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Keyword)),
                    kernel: Kernel::Elementwise(callback!(eval_keyword)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::LocalName,
            names: Nameable::named("local_name"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Keyword]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_local_name)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Namespace,
            names: Nameable::named("namespace"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Keyword]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_namespace)),
                volatility: Volatility::Immutable,
            }]),
        },
        uri_def(ScalarId::UriScheme, "uri_scheme", ScalarType::Utf8, callback!(eval_uri_scheme)),
        uri_def(ScalarId::UriUserInfo, "uri_user_info", ScalarType::Utf8, callback!(eval_uri_user_info)),
        uri_def(ScalarId::UriHost, "uri_host", ScalarType::Utf8, callback!(eval_uri_host)),
        uri_def(ScalarId::UriPort, "uri_port", ScalarType::I32, callback!(eval_uri_port)),
        uri_def(ScalarId::UriPath, "uri_path", ScalarType::Utf8, callback!(eval_uri_path)),
        uri_def(ScalarId::UriQuery, "uri_query", ScalarType::Utf8, callback!(eval_uri_query)),
        uri_def(ScalarId::UriFragment, "uri_fragment", ScalarType::Utf8, callback!(eval_uri_fragment)),
    ]
}

fn series_and_misc_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Patch,
            names: Nameable::with_aliases("_patch", &["patch"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(|args| Ok(super::operand(args, 0)?.join(super::operand(args, 1)?))),
                kernel: Kernel::Elementwise(callback!(eval_patch)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Set,
            names: Nameable::named("set"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 0, pattern: TypePattern::Any },
                result: ResultRule::Derived(set_result_type),
                kernel: Kernel::Typed(callback!(eval_set)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::GenerateSeries,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 4, pattern: TypePattern::Any },
                result: ResultRule::Derived(crate::series::result_type),
                kernel: Kernel::Elementwise(callback!(crate::series::materialize)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::IntegerSeriesCardinality,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 4, pattern: TypePattern::Any },
                result: i32_nullable(),
                kernel: Kernel::Elementwise(callback!(crate::series::cardinality)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::IntegerSeriesNth,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 3, max: 5, pattern: TypePattern::Any },
                result: ResultRule::Derived(series_nth_result_type),
                kernel: Kernel::Elementwise(callback!(crate::series::nth)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::RowNumber,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(callback!(|_, _| Err(col_err("ROW_NUMBER runs as a window/ordinal operator")))),
                volatility: Volatility::Volatile,
            }]),
        },
        FunctionDef {
            id: ScalarId::LocalRowNumber,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(callback!(|_, _| Err(col_err("LOCAL_ROW_NUMBER runs as a window/ordinal operator")))),
                volatility: Volatility::Volatile,
            }]),
        },
        FunctionDef {
            id: ScalarId::EntitySortKey,
            names: Nameable::named("entity_sort_key"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(callback!(eval_entity_sort_key)),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = collection_access_defs();
    out.extend(keyword_and_uri_defs());
    out.extend(series_and_misc_defs());
    out
}
