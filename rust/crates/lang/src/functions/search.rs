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
        super::single(
            ScalarId::Match, Nameable::named("match"),
            Params::Optional { min: 2, max: 3, pattern: TypePattern::Any }, ResultRule::Derived(|args| document_result(LogicalType::Scalar(ScalarType::Bool), args)),
            Kernel::Elementwise(callback!(eval_match)), Volatility::Immutable,
        ),
        super::compute(ScalarId::SearchScore, Nameable::named("search_score"), vec![
            super::overload(
                Params::fixed([TypePattern::Any, TypePattern::Any]), f64_nullable(),
                Kernel::Elementwise(callback!(eval_deferred_index_fn)), Volatility::Stable,
            ),
            super::overload(
                Params::fixed([TypePattern::Any, TypePattern::Any, TypePattern::Any]), f64_nullable(),
                Kernel::Elementwise(callback!(eval_deferred_index_fn)), Volatility::Stable,
            ),
        ]),
        super::single(
            ScalarId::SearchLength, Nameable::named("search_length"),
            Params::Optional { min: 1, max: 2, pattern: TypePattern::Any }, ResultRule::Derived(|args| document_result(LogicalType::Scalar(ScalarType::I64), args)),
            Kernel::Elementwise(callback!(eval_search_length)), Volatility::Immutable,
        ),
        super::single(
            ScalarId::SearchTokenCount, Nameable::named("search_token_count"),
            Params::Optional { min: 1, max: 2, pattern: TypePattern::Any }, ResultRule::Derived(|args| document_result(LogicalType::Scalar(ScalarType::I64), args)),
            Kernel::Elementwise(callback!(eval_search_token_count)), Volatility::Immutable,
        ),
        super::single(
            ScalarId::SearchTerms, Nameable::named("search_terms"),
            Params::Optional { min: 1, max: 2, pattern: TypePattern::Any }, ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
            Kernel::Elementwise(callback!(eval_search_terms)), Volatility::Immutable,
        ),
        super::single(
            ScalarId::SearchTermMatches, Nameable::named("search_term_matches"),
            Params::Optional { min: 2, max: 3, pattern: TypePattern::Any }, ResultRule::Derived(|args| document_result(LogicalType::list(LogicalType::Scalar(ScalarType::Bool)), args)),
            Kernel::Elementwise(callback!(eval_search_term_matches)), Volatility::Immutable,
        ),
        super::single(
            ScalarId::SearchCorpusFingerprint, Nameable::named("search_corpus_fingerprint"),
            Params::fixed([TypePattern::Any, TypePattern::Any]), ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
            Kernel::Elementwise(callback!(eval_search_corpus_fingerprint)), Volatility::Immutable,
        ),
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
