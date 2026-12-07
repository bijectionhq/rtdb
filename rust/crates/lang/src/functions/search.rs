//! Full-text search and vector similarity scalar callables (Pass I §3.2, X3r''').

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn search_err(msg: &str) -> Anomaly {
    Anomaly::incorrect("xtdb.expression/function-type-mismatch", msg)
}

fn eval_cosine_distance(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(search_err("COSINE_DISTANCE expects 2 arguments")); };
    if is_null(a) || is_null(b) { return Ok(Value::Null); }
    let (Some(va), Some(vb)) = (a.list_view(), b.list_view()) else {
        return Err(search_err("COSINE_DISTANCE requires numeric list operands"));
    };
    if va.len() != vb.len() {
        return Err(Anomaly::incorrect(
            "xtdb.expression/vector-dimension-mismatch",
            format!("Vector dimensions differ: {} vs {}", va.len(), vb.len()),
        ));
    }
    if va.is_empty() {
        return Ok(Value::Null);
    }
    let mut dot = 0.0f64;
    let mut norm_a = 0.0f64;
    let mut norm_b = 0.0f64;
    for i in 0..va.len() {
        let (Some(x), Some(y)) = (va.float_component(i), vb.float_component(i)) else {
            return Err(search_err("COSINE_DISTANCE requires finite numeric vector elements"));
        };
        dot += x * y;
        norm_a += x * x;
        norm_b += y * y;
    }
    let denom = (norm_a * norm_b).sqrt();
    if denom == 0.0 || !denom.is_finite() {
        return Ok(Value::Null);
    }
    Ok(Value::F64(1.0 - (dot / denom).clamp(-1.0, 1.0)))
}

fn eval_cosine_distance_f32(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    match eval_cosine_distance(args, ctx)? {
        Value::F64(v) => Ok(Value::F32(v as f32)),
        other => Ok(other),
    }
}

fn eval_search_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Err(search_err("SEARCH_LENGTH expects at least 1 argument")); };
    if is_null(first) { return Ok(Value::Null); }
    let Value::Utf8(text) = first else { return Err(search_err("SEARCH_LENGTH requires text input")); };
    Ok(Value::I64(text.split_whitespace().count() as i64))
}

fn eval_deferred_index_fn(_args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Err(Anomaly::incorrect(
        "rtdb.search/requires-index",
        "Search or vector index function requires scan/index binding",
    ))
}

fn f64_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64))
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::SearchScore,
            names: Nameable::named("search_score"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 2, pattern: TypePattern::Any },
                result: f64_nullable(),
                kernel: Kernel::Elementwise(eval_deferred_index_fn),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchLength,
            names: Nameable::named("search_length"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(eval_search_length),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchCorpusFingerprint,
            names: Nameable::named("search_corpus_fingerprint"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8)),
                kernel: Kernel::Elementwise(eval_deferred_index_fn),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::RankAdmittedCount,
            names: Nameable::named("rank_admitted_count"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(eval_deferred_index_fn),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CosineDistance,
            names: Nameable::named("cosine_distance"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::List, TypePattern::List]),
                result: f64_nullable(),
                kernel: Kernel::Elementwise(eval_cosine_distance),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CosineDistanceF32,
            names: Nameable::named("cosine_distance_f32"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::List, TypePattern::List]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F32)),
                kernel: Kernel::Elementwise(eval_cosine_distance_f32),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::ApproximateNearest,
            names: Nameable::named("approximate_nearest"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 2, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
                kernel: Kernel::Elementwise(eval_deferred_index_fn),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}
