//! String, identifier-quoting, and regex scalar callables (Pass I §3.2, §3.1).
//!
//! `quote_ident` delegates directly to `rtdb_sql_syntax::ident::quote_ident`, sharing the single lexicon.
//! `parse_ident` reads that output back with `rtdb_sql_syntax::ident::parse_qualified`.
//! `lower` and `upper` carry both text overloads and period-bound overloads in one `FunctionDef`
//! so the catalog has one canonical name per callable.

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub use execution::str_values;
#[cfg(feature = "eval")]
use execution::{
    eval_concat, eval_concat_binary, eval_sql_str, eval_sql_format, eval_octet_length, octet_length_column,
    concat_column, concat_binary_column, eval_trim, eval_ltrim, eval_rtrim, eval_substring, eval_overlay,
    eval_position, eval_octet_position, eval_replace, eval_sql_replace, eval_sql_overlay, eval_split_part,
    eval_quote_ident, eval_parse_ident, eval_format, eval_like, eval_ilike, eval_like_regex,
    eval_regexp_replace, eval_string_to_array,
};
#[cfg(feature = "eval")]
use crate::kernel::TextFn;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn utf8_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8))
}

fn i32_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32))
}

fn bool_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool))
}

fn concat_and_str_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Concat,
            names: Nameable::named("concat"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::Variadic { min: 1, pattern: TypePattern::Text },
                    result: utf8_nullable(),
                    kernel: Kernel::column(callback!(concat_column), callback!(eval_concat)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Exact(ScalarType::Binary), TypePattern::Exact(ScalarType::Binary)]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::column(callback!(concat_binary_column), callback!(eval_concat_binary)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Str,
            names: Nameable::named("str"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Oid]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(callback!(str_values)),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::Variadic { min: 0, pattern: TypePattern::Any },
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(callback!(str_values)),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::SqlStr,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Oid]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(callback!(eval_sql_str)),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::Variadic { min: 0, pattern: TypePattern::Any },
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(callback!(eval_sql_str)),
                    volatility: Volatility::Stable,
                },
            ]),
        },
    ]
}

fn length_and_case_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Length,
            names: Nameable::with_aliases("length", &["char_length", "character_length"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: i32_nullable(),
                kernel: Kernel::Text(callback!(TextFn::Count(|text| text.chars().count()))),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::OctetLength,
            names: Nameable::named("octet_length"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: i32_nullable(),
                    kernel: Kernel::Text(callback!(TextFn::Count(str::len))),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary]),
                    result: i32_nullable(),
                    kernel: Kernel::column(callback!(octet_length_column), callback!(eval_octet_length)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Lower,
            names: Nameable::named("lower"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Text(callback!(TextFn::Text(str::to_lowercase))),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Period]),
                    result: super::period::period_bound_type(),
                    kernel: Kernel::Elementwise(callback!(super::period::eval_period_lower)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Upper,
            names: Nameable::named("upper"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Text(callback!(TextFn::Text(str::to_uppercase))),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Period]),
                    result: super::period::period_bound_type(),
                    kernel: Kernel::Elementwise(callback!(super::period::eval_period_upper)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
    ]
}

fn trim_def(id: ScalarId, names: Nameable, unary: crate::kernel::TextTransform, binary: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![
            ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Text(unary),
                volatility: Volatility::Immutable,
            },
            ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(binary),
                volatility: Volatility::Immutable,
            },
            ComputeOverload {
                params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(binary),
                volatility: Volatility::Immutable,
            },
        ]),
    }
}

fn trim_and_slice_defs() -> Vec<FunctionDef> {
    vec![
        trim_def(ScalarId::Trim, Nameable::with_aliases("trim", &["btrim"]), callback!(TextFn::Text(|t| t.trim().to_owned())), callback!(eval_trim)),
        trim_def(ScalarId::Ltrim, Nameable::with_aliases("ltrim", &["trim_leading"]), callback!(TextFn::Text(|t| t.trim_start().to_owned())), callback!(eval_ltrim)),
        trim_def(ScalarId::Rtrim, Nameable::with_aliases("rtrim", &["trim_trailing"]), callback!(TextFn::Text(|t| t.trim_end().to_owned())), callback!(eval_rtrim)),
        FunctionDef {
            id: ScalarId::Substring,
            names: Nameable::with_aliases("substring", &["substr"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_substring)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_substring)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Int]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::Elementwise(callback!(eval_substring)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Int, TypePattern::Int]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::Elementwise(callback!(eval_substring)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Overlay,
            names: Nameable::named("overlay"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_overlay)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_overlay)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
    ]
}

fn edit_and_position_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Position,
            names: Nameable::named("position"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                result: i32_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_position)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::OctetPosition,
            names: Nameable::named("octet_position"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                result: i32_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_octet_position)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Replace,
            names: Nameable::named("replace"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_replace)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SqlReplace,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_sql_replace)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SqlOverlay,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_sql_overlay)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Reverse,
            names: Nameable::named("reverse"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Text(callback!(TextFn::Text(|text| text.chars().rev().collect()))),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SplitPart,
            names: Nameable::named("split_part"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_split_part)),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

fn format_and_ident_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Format,
            names: Nameable::named("format"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| utf8_nullable().derive(std::slice::from_ref(super::operand(args, 0)?))),
                kernel: Kernel::Elementwise(callback!(eval_format)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SqlFormat,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| utf8_nullable().derive(std::slice::from_ref(super::operand(args, 0)?))),
                kernel: Kernel::Elementwise(callback!(eval_sql_format)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::QuoteIdent,
            names: Nameable::named("quote_ident"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_quote_ident)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::ParseIdent,
            names: Nameable::named("parse_ident"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                    kernel: Kernel::Elementwise(callback!(eval_parse_ident)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Bool]),
                    result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                    kernel: Kernel::Elementwise(callback!(eval_parse_ident)),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
    ]
}

fn pattern_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Like,
            names: Nameable::named("like"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(callback!(eval_like)), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Binary, TypePattern::Binary]), result: bool_nullable(), kernel: Kernel::Elementwise(callback!(eval_like)), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(callback!(eval_like)), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::Ilike,
            names: Nameable::named("ilike"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(callback!(eval_ilike)), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(callback!(eval_ilike)), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::LikeRegex,
            names: Nameable::named("like_regex"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                result: bool_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_like_regex)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::RegexpReplace,
            names: Nameable::named("regexp_replace"),
            body: Body::Compute(vec![
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text]),
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text, TypePattern::Any]),
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int, TypePattern::Text]),
            ].into_iter().map(|params| ComputeOverload {
                params,
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_regexp_replace)),
                volatility: Volatility::Immutable,
            }).collect()),
        },
    ]
}

fn overlay_and_array_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::DefaultOverlayLength,
            names: Nameable::named("default_overlay_length"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Text]), result: i32_nullable(), kernel: Kernel::Text(callback!(TextFn::Count(|text| text.chars().count()))), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Binary]), result: i32_nullable(), kernel: Kernel::column(callback!(octet_length_column), callback!(eval_octet_length)), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::StringToArray,
            names: Nameable::named("string_to_array"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| {
                    let output = LogicalType::list(LogicalType::Scalar(ScalarType::Utf8).maybe());
                    ResultRule::FixedNullable(output).derive(std::slice::from_ref(super::operand(args, 0)?))
                }),
                kernel: Kernel::Elementwise(callback!(eval_string_to_array)),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = concat_and_str_defs();
    out.extend(length_and_case_defs());
    out.extend(trim_and_slice_defs());
    out.extend(edit_and_position_defs());
    out.extend(format_and_ident_defs());
    out.extend(pattern_defs());
    out.extend(overlay_and_array_defs());
    out
}
