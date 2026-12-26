//! Full-text search and vector similarity scalar callables (Pass I §3.2, X3r''').

use rtdb_text::{Analyzer, query::Query, score::stored_length};
use sha2::{Digest, Sha256};
use rtdb_value::{
    cosine_range,
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod search_step;
use search_step::{Answer, Held, Rank, Shape};

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

/// What an argument holds, and its text where it holds one.
fn held(value: &Value) -> (Held, &str) {
    match value {
        Value::Null | Value::Undefined => (Held::Null, ""),
        Value::Utf8(text) => (Held::Text, text.as_str()),
        _ => (Held::Other, ""),
    }
}

/// The operands of a call, and the analyzer that it names after them or the simple one.
fn operands<'a, const N: usize>(args: &'a [Value], arity: &str) -> Result<(&'a [Value; N], Analyzer)> {
    let misshapen = || search_err(arity);
    let named = match search_step::shape(args.len(), N) {
        Shape::Bare => None,
        Shape::Analyzed => args.last(),
        Shape::Misshapen => return Err(misshapen()),
    };
    Ok((args.first_chunk().ok_or_else(misshapen)?, parse_analyzer(named)?))
}

fn search_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

/// Component `index` of a `cosine_distance` operand, as the kernel reads it: a finite number.
pub fn vector_component(view: rtdb_value::list_value::ListView<'_>, index: usize) -> Result<f64> {
    view.cosine_component(index).ok_or_else(|| {
        Anomaly::from_code(crate::errors::COMPONENT, "Vector components must be finite numbers")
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
        return Err(Anomaly::from_code(crate::errors::ZERO_NORM, "Cosine distance requires a nonzero vector"));
    }
    let mut right_scale = 0.0f64;
    for i in 0..len {
        right_scale = right_scale.max(right(i)?.abs());
    }
    if right_scale == 0.0 {
        return Err(Anomaly::from_code(crate::errors::ZERO_NORM, "Cosine distance requires a nonzero vector"));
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
    Ok(cosine_range::distance(dot / (norm_a * norm_b).sqrt()))
}

fn eval_cosine_distance(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(search_err("COSINE_DISTANCE expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    let (Some(va), Some(vb)) = (a.list_view(), b.list_view()) else {
        return Err(Anomaly::from_code(crate::errors::TYPE, "Cosine distance requires numeric lists"));
    };
    if !search_step::comparable(va.len(), vb.len()) {
        return Err(Anomaly::from_code(crate::errors::DIMENSIONS, format!("Cosine distance requires equal non-empty dimensions: {} vs {}", va.len(), vb.len())));
    }
    let distance = cosine_distance_with(va.len(), |i| vector_component(va, i), |i| vector_component(vb, i))?;
    Ok(Value::F64(distance))
}

/// Component `index` of an operand of `cosine_distance_f32`.
fn f32_component(view: rtdb_value::list_value::ListView<'_>, index: usize) -> Result<f64> {
    match view.typed_float(index) {
        Some(rtdb_value::list_value::FloatComponent::F32(v)) if v.is_finite() => Ok(f64::from(v)),
        _ => Err(Anomaly::from_code(crate::errors::COMPONENT, "F32 cosine requires finite float32 components")),
    }
}

/// The square of the length of the probe, which must have a direction.
fn probe_square(probe: rtdb_value::list_value::ListView<'_>) -> Result<f64> {
    if !search_step::probe_admitted(probe.len()) {
        return Err(Anomaly::from_code(crate::errors::DIMENSIONS, "The f32 cosine probe requires between 1 and 4096 components"));
    }
    let mut square = 0.0f64;
    for i in 0..probe.len() {
        let v = f32_component(probe, i)?;
        square += v * v;
    }
    if square == 0.0 {
        return Err(Anomaly::from_code(crate::errors::ZERO_NORM, "The f32 cosine probe must be nonzero"));
    }
    Ok(square)
}

/// The distance of a stored vector from the probe, null for the zero vector.
fn cosine_from_probe(
    vector: rtdb_value::list_value::ListView<'_>, probe: rtdb_value::list_value::ListView<'_>, probe_sq: f64,
) -> Result<Value> {
    if !search_step::comparable(vector.len(), probe.len()) {
        return Err(Anomaly::from_code(crate::errors::DIMENSIONS, "F32 cosine requires vectors of equal dimension"));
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
        Value::F64(cosine_range::distance(dot / (probe_sq.sqrt() * vec_sq.sqrt())))
    })
}

fn eval_cosine_distance_f32(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [vector, probe] = args else {
        return Err(search_err("COSINE_DISTANCE_F32 expects 2 arguments"));
    };
    if is_null(probe) {
        return Ok(Value::Null);
    }
    let no_list = || Anomaly::from_code(crate::errors::TYPE, "Cosine distance requires numeric lists");
    let probe = probe.list_view().ok_or_else(no_list)?;
    let probe_sq = probe_square(probe)?;
    if is_null(vector) {
        return Ok(Value::Null);
    }
    cosine_from_probe(vector.list_view().ok_or_else(no_list)?, probe, probe_sq)
}

fn parse_analyzer(value: Option<&Value>) -> Result<Analyzer> {
    match value {
        None => Ok(Analyzer::Simple),
        Some(Value::Utf8(name)) => Analyzer::require(name),
        Some(_) => Err(search_err("Search analyzer must be a string")),
    }
}

fn eval_match(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let ([doc, query], analyzer) = operands::<2>(args, "MATCH expects 2 or 3 arguments")?;
    let ((doc, doc_text), (query, query_text)) = (held(doc), held(query));
    match search_step::match_answer(doc, query) {
        Answer::Evaluated => Ok(Value::Bool(Query::analyzed(analyzer, query_text)?.matches_text(doc_text))),
        Answer::Null => Ok(Value::Null),
        Answer::Refused => Err(search_err("MATCH query must be a string")),
    }
}

/// The tokens of the document of a call, or `None` for one that is no text.
fn document_tokens(args: &[Value], arity: &str) -> Result<Option<usize>> {
    let ([doc], analyzer) = operands::<1>(args, arity)?;
    let (doc, text) = held(doc);
    Ok(match search_step::document_answer(doc) {
        Answer::Evaluated => Some(analyzer.count_tokens(text).len()),
        Answer::Null | Answer::Refused => None,
    })
}

fn eval_search_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let count = document_tokens(args, "SEARCH_LENGTH expects 1 or 2 arguments")?;
    Ok(count.map_or(Value::Null, |count| Value::I64(i64::from(stored_length(count)))))
}

fn eval_search_token_count(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let count = document_tokens(args, "SEARCH_TOKEN_COUNT expects 1 or 2 arguments")?;
    Ok(count.map_or(Value::Null, |count| Value::I64(count as i64)))
}

fn eval_search_terms(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let ([query], analyzer) = operands::<1>(args, "SEARCH_TERMS expects 1 or 2 arguments")?;
    let (query, text) = held(query);
    match search_step::query_answer(query) {
        Answer::Evaluated => {
            let parsed = Query::analyzed(analyzer, text)?;
            Ok(Value::list(parsed.terms().iter().map(|term| Value::Utf8(term.clone())).collect()))
        }
        Answer::Null => Ok(Value::Null),
        Answer::Refused => Err(search_err("SEARCH_TERMS requires text input")),
    }
}

fn eval_search_term_matches(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let ([doc, query], analyzer) = operands::<2>(args, "SEARCH_TERM_MATCHES expects 2 or 3 arguments")?;
    let ((doc, doc_text), (query, query_text)) = (held(doc), held(query));
    match search_step::match_answer(doc, query) {
        Answer::Evaluated => {
            let counts = Query::analyzed(analyzer, query_text)?.term_frequencies(doc_text);
            Ok(Value::list(counts.into_iter().map(|count| Value::Bool(search_step::occurs(count))).collect()))
        }
        Answer::Null => Ok(Value::Null),
        Answer::Refused => Err(search_err("SEARCH_TERM_MATCHES query must be a string")),
    }
}

/// Adds a text with its length before it, so that no two corpora have one encoding.
fn digest_text(digest: &mut Sha256, text: &str) {
    digest.update((text.len() as u64).to_be_bytes());
    digest.update(text.as_bytes());
}

fn eval_search_corpus_fingerprint(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let invalid = || search_err("A search fingerprint requires equally sized arrays of text ids and bodies");
    let [ids, bodies] = args else { return Err(invalid()); };
    if is_null(ids) || is_null(bodies) {
        return Ok(Value::Null);
    }
    let (Some(ids), Some(bodies)) = (ids.list_view(), bodies.list_view()) else {
        return Err(invalid());
    };
    if !search_step::paired(ids.len(), bodies.len()) {
        return Err(invalid());
    }
    let mut digest = Sha256::new_with_prefix(b"rtdb.search.corpus.v1\0");
    for row in 0..ids.len() {
        ctx.check_cancelled()?;
        digest_text(&mut digest, ids.utf8(row).ok_or_else(invalid)?);
        digest_text(&mut digest, bodies.utf8(row).ok_or_else(invalid)?);
    }
    let bytes = digest.finalize();
    ctx.reserve(bytes.len())?;
    Ok(Value::Binary(bytes.to_vec()))
}

fn eval_rank_admitted_count(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [count, limit] = args else {
        return Err(search_err("RANK_ADMITTED_COUNT expects a count and a limit"));
    };
    if is_null(count) || is_null(limit) {
        return Ok(Value::Null);
    }
    let nonnegative = |value| search_step::count_of(rtdb_value::numeric::integer(value))
        .ok_or_else(|| search_err("RANK_ADMITTED_COUNT requires nonnegative integers"));
    match search_step::rank(nonnegative(count)?, nonnegative(limit)?) {
        Rank::Admitted(count) => Ok(Value::I64(count)),
        Rank::Beyond => Err(Anomaly::from_code(crate::errors::RANK_BOUND, "The rank candidate count exceeds its bound")),
        Rank::TooWide => Err(Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "The rank candidate count exceeds signed 64 bits")),
    }
}

fn eval_deferred_index_fn(_args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Err(Anomaly::from_code(crate::errors::REQUIRES_INDEX, "Search or vector index function requires scan/index binding"))
}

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
                kernel: Kernel::Elementwise(eval_match),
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
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Any, TypePattern::Any]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(eval_deferred_index_fn),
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
                kernel: Kernel::Elementwise(eval_search_length),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTokenCount,
            names: Nameable::named("search_token_count"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 1, max: 2, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| document_result(LogicalType::Scalar(ScalarType::I64), args)),
                kernel: Kernel::Elementwise(eval_search_token_count),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTerms,
            names: Nameable::named("search_terms"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 1, max: 2, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                kernel: Kernel::Elementwise(eval_search_terms),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTermMatches,
            names: Nameable::named("search_term_matches"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| document_result(LogicalType::list(LogicalType::Scalar(ScalarType::Bool)), args)),
                kernel: Kernel::Elementwise(eval_search_term_matches),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchCorpusFingerprint,
            names: Nameable::named("search_corpus_fingerprint"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(eval_search_corpus_fingerprint),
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
                kernel: Kernel::Elementwise(eval_rank_admitted_count),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CosineDistance,
            names: Nameable::named("cosine_distance"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use crate::{
        ComputeDispatch, EmptyCatalogNames, FunctionCatalog, NeverCancelled, Resolved, Selected,
        StatementInstant, };

    fn test_ctx<'a>(budget: &'a std::sync::Arc<MemoryBudget>, allocation: &'a rtdb_budget::allocation::AllocationScope) -> EvalContext<'a> {
        EvalContext {
            budget,
            allocation,
            cancellation: &NeverCancelled,
            statement_instant: StatementInstant::pinned(rtdb_value::instant_text::Instant::new(0, 0).unwrap()),
            timezone: rtdb_value::zone::ZoneId::utc(),
            entropy: None,
            names: &EmptyCatalogNames,
            text_scores: None,
            snapshot_token: None,
            principal: Some("test"),
            database: "xtdb",
            search_path: &[],
            server_version: "test",
        }
    }

    #[test]
    fn match_uses_boolean_phrase_and_pattern_meaning() {
        let budget = MemoryBudget::new(4 << 20);
        let allocation = rtdb_budget::allocation::AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&budget, &allocation);
        let matches = |doc: &str, query: &str| {
            eval_match(&[Value::Utf8(doc.into()), Value::Utf8(query.into())], &ctx)
        };
        let query = r#""red fox" OR dog~1 AND NOT paid"#;
        assert_eq!(matches("red fox paid", query).unwrap(), Value::Bool(true));
        assert_eq!(matches("fox red paid", query).unwrap(), Value::Bool(false));
        assert_eq!(matches("dogs run", query).unwrap(), Value::Bool(true));
        assert_eq!(matches("dogs paid", query).unwrap(), Value::Bool(false));
        assert_eq!(matches("foxes", "fox*").unwrap(), Value::Bool(true));
        assert_eq!(matches("red fox", r#""red"#).unwrap_err().code, rtdb_text::errors::INVALID_SEARCH_QUERY);
    }

    /// The rounded cosine of (1, 1, 1) with itself passes 1 where the two lengths are rooted apart. (Unrun.)
    #[test]
    fn the_two_cosine_distances_have_one_range() {
        let budget = MemoryBudget::new(4 << 20);
        let allocation = rtdb_budget::allocation::AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&budget, &allocation);
        let vector = |components: &[f32]| Value::list(components.iter().copied().map(Value::F32).collect());
        let root = 3.0_f64.sqrt();
        assert!(1.0 - 3.0 / (root * root) < 0.0);
        for (left, right, expected) in [([1.0, 1.0, 1.0], [1.0, 1.0, 1.0], 0.0), ([1.0, 1.0, 1.0], [-1.0, -1.0, -1.0], 2.0)] {
            let args = [vector(&left), vector(&right)];
            assert_eq!(eval_cosine_distance_f32(&args, &ctx).unwrap(), Value::F64(expected));
            assert_eq!(eval_cosine_distance(&args, &ctx).unwrap(), Value::F64(expected));
        }
    }

    #[test]
    fn search_scalars_register_with_the_deferred_corpus_score() {
        let catalog = FunctionCatalog::builtins();
        assert_eq!(catalog.resolve("match"), Some(Resolved::Scalar(ScalarId::Match)));
        assert_eq!(
            catalog.resolve("search_score"),
            Some(Resolved::Scalar(ScalarId::SearchScore))
        );

        let budget = MemoryBudget::new(4 << 20);
        let allocation = rtdb_budget::allocation::AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&budget, &allocation);

        let match_args = [
            Value::Utf8("quick brown fox".into()),
            Value::Utf8("\"brown fox\"".into()),
        ];
        assert_eq!(eval_match(&match_args, &ctx).unwrap(), Value::Bool(true));

        let arg_types = [
            LogicalType::Scalar(ScalarType::Utf8),
            LogicalType::Scalar(ScalarType::Utf8),
        ];
        assert!(matches!(
            catalog.select_scalar(ScalarId::SearchScore, &arg_types).unwrap(),
            Selected::Compute { .. }
        ));
    }

    #[test]
    fn search_length_and_token_count_use_the_named_analyzer_and_only_length_rounds() {
        let catalog = FunctionCatalog::builtins();
        let budget = MemoryBudget::new(4 << 20);
        let allocation = rtdb_budget::allocation::AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&budget, &allocation);
        let args = [
            Value::Utf8(format!("the {}", "fox ".repeat(41))),
            Value::Utf8("english_stop".into()),
        ];
        let arg_types = [LogicalType::Scalar(ScalarType::Utf8), LogicalType::Scalar(ScalarType::Utf8)];
        let evaluate = |id| {
            let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } =
                catalog.select_scalar(id, &arg_types).unwrap()
            else { panic!("expected a compute scalar") };
            catalog.compute_overload(handle).unwrap().kernel.eval_row(&args, &result_type, &ctx).unwrap()
        };
        assert_eq!(evaluate(ScalarId::SearchLength), Value::I64(40));
        assert_eq!(evaluate(ScalarId::SearchTokenCount), Value::I64(41));
    }

    #[test]
    fn document_scalar_types_admit_null_for_non_text_documents() {
        let catalog = FunctionCatalog::builtins();
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let integer = LogicalType::Scalar(ScalarType::I64);
        let mixed = LogicalType::from_legs([text.clone(), integer.clone()]);
        let boolean = LogicalType::Scalar(ScalarType::Bool);
        for (id, has_query, result) in [
            (ScalarId::Match, true, boolean.clone()),
            (ScalarId::SearchLength, false, integer.clone()),
            (ScalarId::SearchTokenCount, false, integer.clone()),
            (ScalarId::SearchTermMatches, true, LogicalType::list(boolean)),
        ] {
            for (document, expected) in [
                (text.clone(), result.clone()),
                (integer.clone(), result.clone().maybe()),
                (mixed.clone(), result.clone().maybe()),
                (text.clone().maybe(), result.clone().maybe()),
                (LogicalType::Null, LogicalType::Null),
            ] {
                let mut args = vec![document];
                if has_query {
                    args.push(text.clone());
                }
                let Selected::Compute { result_type, .. } = catalog.select_scalar(id, &args).unwrap() else {
                    panic!("expected a compute overload for {id:?}");
                };
                assert_eq!(result_type, expected, "{id:?} for {args:?}");
            }
        }
    }

    #[test]
    fn corpus_fingerprint_preserves_the_ordered_text_pair_encoding() {
        let budget = MemoryBudget::new(4 << 20);
        let allocation = rtdb_budget::allocation::AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&budget, &allocation);
        let texts = |values: &[&str]| Value::list(values.iter().map(|text| Value::Utf8((*text).into())).collect());
        let ids = texts(&["1", "2"]);
        let bodies = texts(&["a", "b"]);
        let expected = Value::Binary(vec![
            0xa0, 0xe7, 0xcf, 0x08, 0x77, 0x4b, 0x88, 0x70, 0x74, 0x9a, 0xa6, 0x87, 0x0b, 0x1a, 0x24, 0xab,
            0xbf, 0x8f, 0xcb, 0x29, 0x4d, 0xaf, 0xea, 0x58, 0xde, 0x4f, 0x48, 0x85, 0x39, 0xb0, 0xc9, 0xac,
        ]);
        assert_eq!(eval_search_corpus_fingerprint(&[ids.clone(), bodies], &ctx).unwrap(), expected);
        assert_ne!(eval_search_corpus_fingerprint(&[ids.clone(), texts(&["b", "a"])], &ctx).unwrap(), expected);
        assert_eq!(eval_search_corpus_fingerprint(&[ids.clone(), Value::Null], &ctx).unwrap(), Value::Null);
        assert_eq!(eval_search_corpus_fingerprint(&[ids, texts(&["a"])], &ctx).unwrap_err().code, crate::errors::FUNCTION_TYPE_MISMATCH);
    }
}
