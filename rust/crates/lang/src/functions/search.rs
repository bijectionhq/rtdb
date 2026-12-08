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
    Anomaly::incorrect("rtdb.lang/function-type-mismatch", msg)
}

/// Component `index` of a `cosine_distance` operand, as the kernel reads it: a finite number.
pub fn vector_component(view: rtdb_value::list_value::ListView<'_>, index: usize) -> Result<f64> {
    let val = match view {
        rtdb_value::list_value::ListView::Values(values) => {
            rtdb_value::numeric::number(&values[index])
        }
        _ => view.float_component(index),
    };
    val.filter(|v| v.is_finite()).ok_or_else(|| {
        Anomaly::incorrect("rtdb.vector/component", "Vector components must be finite numbers")
    })
}

/// The one `cosine_distance` kernel over two operands of `len` components each, read through `left` and `right`:
/// each side is scaled by its largest magnitude, and a zero side is refused. Side-index readers rank with it so
/// their bounds are the rows' exact order keys (Pass K K-31).
pub fn cosine_distance_with(
    len: usize,
    left: impl Fn(usize) -> Result<f64>,
    right: impl Fn(usize) -> Result<f64>,
) -> Result<f64> {
    let mut left_scale = 0.0f64;
    for i in 0..len {
        left_scale = left_scale.max(left(i)?.abs());
    }
    if left_scale == 0.0 {
        return Err(Anomaly::incorrect(
            "rtdb.vector/zero-norm",
            "Cosine distance requires a nonzero vector",
        ));
    }
    let mut right_scale = 0.0f64;
    for i in 0..len {
        right_scale = right_scale.max(right(i)?.abs());
    }
    if right_scale == 0.0 {
        return Err(Anomaly::incorrect(
            "rtdb.vector/zero-norm",
            "Cosine distance requires a nonzero vector",
        ));
    }
    let mut dot = 0.0f64;
    let mut norm_a = 0.0f64;
    let mut norm_b = 0.0f64;
    for i in 0..len {
        let x = left(i)? / left_scale;
        let y = right(i)? / right_scale;
        dot += x * y;
        norm_a += x * x;
        norm_b += y * y;
    }
    let similarity = dot / (norm_a * norm_b).sqrt();
    Ok(1.0 - similarity.clamp(-1.0, 1.0))
}

fn eval_cosine_distance(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(search_err("COSINE_DISTANCE expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    let (Some(va), Some(vb)) = (a.list_view(), b.list_view()) else {
        return Err(Anomaly::incorrect("rtdb.vector/type", "Cosine distance requires numeric lists"));
    };
    if va.len() != vb.len() || va.is_empty() {
        return Err(Anomaly::incorrect(
            "rtdb.vector/dimensions",
            format!("Cosine distance requires equal non-empty dimensions: {} vs {}", va.len(), vb.len()),
        ));
    }
    let distance = cosine_distance_with(va.len(), |i| vector_component(va, i), |i| vector_component(vb, i))?;
    Ok(Value::F64(distance))
}

fn eval_cosine_distance_f32(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [vector, probe] = args else {
        return Err(search_err("COSINE_DISTANCE_F32 expects 2 arguments"));
    };
    if is_null(probe) {
        return Ok(Value::Null);
    }
    let Some(probe) = probe.list_view() else {
        return Err(Anomaly::incorrect("rtdb.vector/type", "Cosine distance requires numeric lists"));
    };
    if !(1..=4096).contains(&probe.len()) {
        return Err(Anomaly::incorrect(
            "rtdb.vector/dimensions",
            "The f32 cosine probe requires between 1 and 4096 components",
        ));
    }
    let f32_component = |view: rtdb_value::list_value::ListView<'_>, i: usize| match view.typed_float(i) {
        Some(rtdb_value::list_value::FloatComponent::F32(v)) if v.is_finite() => Ok(f64::from(v)),
        _ => Err(Anomaly::incorrect(
            "rtdb.vector/component",
            "F32 cosine requires finite float32 components",
        )),
    };
    let mut probe_sq = 0.0f64;
    for i in 0..probe.len() {
        let v = f32_component(probe, i)?;
        probe_sq += v * v;
    }
    if probe_sq == 0.0 {
        return Err(Anomaly::incorrect(
            "rtdb.vector/zero-norm",
            "The f32 cosine probe must be nonzero",
        ));
    }
    if is_null(vector) {
        return Ok(Value::Null);
    }
    let Some(vector) = vector.list_view() else {
        return Err(Anomaly::incorrect("rtdb.vector/type", "Cosine distance requires numeric lists"));
    };
    if vector.len() != probe.len() {
        return Err(Anomaly::incorrect(
            "rtdb.vector/dimensions",
            "F32 cosine requires vectors of equal dimension",
        ));
    }
    let (mut dot, mut vec_sq) = (0.0f64, 0.0f64);
    for i in 0..probe.len() {
        let v = f32_component(vector, i)?;
        dot += f32_component(probe, i)? * v;
        vec_sq += v * v;
    }
    Ok(if vec_sq == 0.0 {
        Value::Null
    } else {
        Value::F64(1.0 - dot / (probe_sq.sqrt() * vec_sq.sqrt()))
    })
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

/// Position of the optional analyzer literal argument in a search function call.
pub fn analyzer_index(id: ScalarId, arity: usize) -> Option<usize> {
    match (id, arity) {
        (ScalarId::Match | ScalarId::SearchScore | ScalarId::SearchTermMatches, 3)
        | (ScalarId::SearchTerms | ScalarId::SearchLength | ScalarId::SearchTokenCount, 2) => {
            Some(arity - 1)
        }
        (ScalarId::SearchScore, 6) => Some(5),
        _ => None,
    }
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Match,
            names: Nameable::named("match"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 2, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
                kernel: Kernel::Elementwise(eval_deferred_index_fn),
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
                    kernel: Kernel::Elementwise(eval_deferred_index_fn),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Any, TypePattern::Any]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(eval_deferred_index_fn),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Any, TypePattern::Any, TypePattern::Any, TypePattern::Any]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(eval_deferred_index_fn),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Any, TypePattern::Any, TypePattern::Any, TypePattern::Any, TypePattern::Any]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(eval_deferred_index_fn),
                    volatility: Volatility::Immutable,
                },
            ]),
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
            id: ScalarId::SearchTokenCount,
            names: Nameable::named("search_token_count"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(eval_search_length),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTerms,
            names: Nameable::named("search_terms"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                kernel: Kernel::Elementwise(eval_deferred_index_fn),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTermMatches,
            names: Nameable::named("search_term_matches"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 2, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Bool))),
                kernel: Kernel::Elementwise(eval_deferred_index_fn),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchCorpusFingerprint,
            names: Nameable::named("search_corpus_fingerprint"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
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
                result: f64_nullable(),
                kernel: Kernel::Elementwise(eval_cosine_distance_f32),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}
