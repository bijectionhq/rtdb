//! Full-text search and vector similarity scalar callables (Pass I §3.2, X3r''').

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod search_step;

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub use execution::{vector_component, cosine_distance_with};
#[cfg(feature = "eval")]
use execution::{
    eval_cosine_distance, eval_cosine_distance_f32, eval_match, eval_search_length, eval_search_token_count,
    eval_search_terms, eval_search_term_matches, eval_search_corpus_fingerprint, eval_rank_admitted_count,
    eval_deferred_index_fn,
};
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use rtdb_value::error::Result;
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn f64_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64))
}

fn document_result(result: LogicalType, args: &[LogicalType]) -> Result<LogicalType> {
    let result = if super::operand(args, 0)?.unencoded() == LogicalType::Scalar(ScalarType::Utf8) {
        result
    } else {
        result.maybe()
    };
    ResultRule::FixedNullable(result).derive(args)
}

/// Position of the optional analyzer literal argument in a search function call.
pub fn analyzer_index(id: ScalarId, arity: usize) -> Option<usize> {
    let operands = match id {
        ScalarId::Match | ScalarId::SearchScore | ScalarId::SearchTermMatches => 2,
        ScalarId::SearchTerms | ScalarId::SearchLength | ScalarId::SearchTokenCount => 1,
        _ => return None,
    };
    search_step::analyzer_place(arity, operands)
}

pub fn defs() -> Vec<FunctionDef> {
    let mut defs = text_defs();
    defs.extend(rank_defs());
    defs
}

fn text_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Match,
            names: Nameable::named("match"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| document_result(LogicalType::Scalar(ScalarType::Bool), args)),
                kernel: Kernel::Elementwise(callback!(eval_match)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchScore,
            names: Nameable::named("search_score"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_deferred_index_fn)),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Any, TypePattern::Any]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_deferred_index_fn)),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::SearchLength,
            names: Nameable::named("search_length"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 1, max: 2, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| document_result(LogicalType::Scalar(ScalarType::I64), args)),
                kernel: Kernel::Elementwise(callback!(eval_search_length)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTokenCount,
            names: Nameable::named("search_token_count"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 1, max: 2, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| document_result(LogicalType::Scalar(ScalarType::I64), args)),
                kernel: Kernel::Elementwise(callback!(eval_search_token_count)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTerms,
            names: Nameable::named("search_terms"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 1, max: 2, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                kernel: Kernel::Elementwise(callback!(eval_search_terms)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTermMatches,
            names: Nameable::named("search_term_matches"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| document_result(LogicalType::list(LogicalType::Scalar(ScalarType::Bool)), args)),
                kernel: Kernel::Elementwise(callback!(eval_search_term_matches)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchCorpusFingerprint,
            names: Nameable::named("search_corpus_fingerprint"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(callback!(eval_search_corpus_fingerprint)),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

fn rank_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::RankAdmittedCount,
            names: Nameable::named("rank_admitted_count"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Int, TypePattern::Int]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(callback!(eval_rank_admitted_count)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CosineDistance,
            names: Nameable::named("cosine_distance"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: f64_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_cosine_distance)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CosineDistanceF32,
            names: Nameable::named("cosine_distance_f32"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::List, TypePattern::List]),
                result: f64_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_cosine_distance_f32)),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}
