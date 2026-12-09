//! Row-local full-text search scalar definitions registered into [`rtdb_lang::FunctionCatalog`] at host assembly
//! (Pass K §2, K-14, X3r''').
//!
//! Every scalar here is a pure function of its row and explicit arguments:
//! - `SEARCH_SCORE(doc, query[, analyzer])` scores with `Statistics::Unit`.
//! - `SEARCH_SCORE(doc, query, documents, tokens, frequencies[, analyzer])` scores with `Statistics::Supplied`.
//! - No constructor accepts a `Read`, `Partition`, derived record, receipt, leaf header, or live state.

use rtdb_lang::{
    Body, ComputeOverload, EvalContext, FunctionDef, Kernel, Nameable, Params, ResultRule,
    ScalarId, TypePattern, Volatility,
};
use rtdb_text::Analyzer;
use crate::Query;
use crate::{bm25::{Statistics, stored_length}, scorer::{Scorer, search_corpus_scorer}};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    value::Value,
};

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn type_err(msg: &str) -> Anomaly {
    Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn parse_analyzer(value: Option<&Value>) -> Result<Analyzer> {
    match value {
        None => Ok(Analyzer::Simple),
        Some(Value::Utf8(name)) => Analyzer::require(name),
        Some(_) => Err(type_err("Search analyzer must be a string")),
    }
}

fn eval_match(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let (doc, query_arg, analyzer_arg) = match args {
        [doc, query] => (doc, query, None),
        [doc, query, analyzer] => (doc, query, Some(analyzer)),
        _ => return Err(type_err("MATCH expects 2 or 3 arguments")),
    };
    let analyzer = parse_analyzer(analyzer_arg)?;
    if is_null(doc) || is_null(query_arg) {
        return Ok(Value::Null);
    }
    let Value::Utf8(query_text) = query_arg else {
        return Err(type_err("MATCH query must be a string"));
    };
    let Value::Utf8(doc_text) = doc else {
        return Ok(Value::Null);
    };
    let parsed = Query::analyzed(analyzer, query_text);
    Ok(Value::Bool(parsed.matches_text(doc_text)))
}

fn eval_search_score(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let (doc, query_arg, supplied, analyzer_arg) = match args {
        [doc, query] => (doc, query, None, None),
        [doc, query, analyzer] => (doc, query, None, Some(analyzer)),
        [doc, query, documents, tokens, frequencies] => {
            (doc, query, Some((documents, tokens, frequencies)), None)
        }
        [doc, query, documents, tokens, frequencies, analyzer] => {
            (doc, query, Some((documents, tokens, frequencies)), Some(analyzer))
        }
        _ => return Err(type_err("SEARCH_SCORE expects 2, 3, 5, or 6 arguments")),
    };
    let analyzer = parse_analyzer(analyzer_arg)?;
    if is_null(doc) || is_null(query_arg) {
        return Ok(Value::Null);
    }
    let Value::Utf8(query_text) = query_arg else {
        return Err(type_err("SEARCH_SCORE query must be a string"));
    };
    let Value::Utf8(doc_text) = doc else {
        return Ok(Value::Null);
    };
    let parsed = Query::analyzed(analyzer, query_text);
    let scorer = match supplied {
        None => Scorer::new(parsed, Statistics::Unit),
        Some((documents, tokens, frequencies)) => {
            if is_null(documents) || is_null(tokens) || is_null(frequencies) {
                return Ok(Value::Null);
            }
            search_corpus_scorer(parsed, documents, tokens, frequencies)?
        }
    };
    Ok(Value::F64(scorer.bm25_text(doc_text)))
}

fn eval_search_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let (doc, analyzer_arg) = match args {
        [doc] => (doc, None),
        [doc, analyzer] => (doc, Some(analyzer)),
        _ => return Err(type_err("SEARCH_LENGTH expects 1 or 2 arguments")),
    };
    let analyzer = parse_analyzer(analyzer_arg)?;
    if is_null(doc) {
        return Ok(Value::Null);
    }
    let Value::Utf8(text) = doc else {
        return Ok(Value::Null);
    };
    let count = analyzer.count_tokens(text).len();
    Ok(Value::I64(i64::from(stored_length(count))))
}

fn eval_search_token_count(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let (doc, analyzer_arg) = match args {
        [doc] => (doc, None),
        [doc, analyzer] => (doc, Some(analyzer)),
        _ => return Err(type_err("SEARCH_TOKEN_COUNT expects 1 or 2 arguments")),
    };
    let analyzer = parse_analyzer(analyzer_arg)?;
    if is_null(doc) {
        return Ok(Value::Null);
    }
    let Value::Utf8(text) = doc else {
        return Ok(Value::Null);
    };
    Ok(Value::I64(analyzer.count_tokens(text).len() as i64))
}

fn eval_search_terms(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let (query_arg, analyzer_arg) = match args {
        [query] => (query, None),
        [query, analyzer] => (query, Some(analyzer)),
        _ => return Err(type_err("SEARCH_TERMS expects 1 or 2 arguments")),
    };
    let analyzer = parse_analyzer(analyzer_arg)?;
    if is_null(query_arg) {
        return Ok(Value::Null);
    }
    let Value::Utf8(text) = query_arg else {
        return Err(type_err("SEARCH_TERMS requires text input"));
    };
    let parsed = Query::analyzed(analyzer, text);
    Ok(Value::list(
        parsed
            .terms()
            .iter()
            .map(|term| Value::Utf8(term.clone()))
            .collect(),
    ))
}

fn eval_search_term_matches(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let (doc, query_arg, analyzer_arg) = match args {
        [doc, query] => (doc, query, None),
        [doc, query, analyzer] => (doc, query, Some(analyzer)),
        _ => return Err(type_err("SEARCH_TERM_MATCHES expects 2 or 3 arguments")),
    };
    let analyzer = parse_analyzer(analyzer_arg)?;
    if is_null(doc) || is_null(query_arg) {
        return Ok(Value::Null);
    }
    let Value::Utf8(query_text) = query_arg else {
        return Err(type_err("SEARCH_TERM_MATCHES query must be a string"));
    };
    let Value::Utf8(doc_text) = doc else {
        return Ok(Value::Null);
    };
    let parsed = Query::analyzed(analyzer, query_text);
    let (_, freqs, _) = parsed.text_terms(doc_text, false);
    Ok(Value::list(
        freqs.into_iter().map(|count| Value::Bool(count > 0)).collect(),
    ))
}

fn f64_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64))
}

/// Returns all row-local search scalar definitions for host-assembly registration into [`rtdb_lang::FunctionCatalog`].
pub fn scalar_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Match,
            names: Nameable::named("match"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic {
                    min: 2,
                    pattern: TypePattern::Any,
                },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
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
                    kernel: Kernel::Elementwise(eval_search_score),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Any, TypePattern::Any]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(eval_search_score),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([
                        TypePattern::Any,
                        TypePattern::Any,
                        TypePattern::Any,
                        TypePattern::Any,
                        TypePattern::Any,
                    ]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(eval_search_score),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([
                        TypePattern::Any,
                        TypePattern::Any,
                        TypePattern::Any,
                        TypePattern::Any,
                        TypePattern::Any,
                        TypePattern::Any,
                    ]),
                    result: f64_nullable(),
                    kernel: Kernel::Elementwise(eval_search_score),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::SearchLength,
            names: Nameable::named("search_length"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic {
                    min: 1,
                    pattern: TypePattern::Any,
                },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(eval_search_length),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTokenCount,
            names: Nameable::named("search_token_count"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic {
                    min: 1,
                    pattern: TypePattern::Any,
                },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(eval_search_token_count),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTerms,
            names: Nameable::named("search_terms"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic {
                    min: 1,
                    pattern: TypePattern::Any,
                },
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(
                    ScalarType::Utf8,
                ))),
                kernel: Kernel::Elementwise(eval_search_terms),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SearchTermMatches,
            names: Nameable::named("search_term_matches"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic {
                    min: 2,
                    pattern: TypePattern::Any,
                },
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(
                    ScalarType::Bool,
                ))),
                kernel: Kernel::Elementwise(eval_search_term_matches),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_lang::{
        EmptyCatalogNames, FunctionCatalogBuilder, NeverCancelled, Resolved, Selected,
        StatementInstant, UnsupportedEntropy,
    };

    fn test_ctx<'a>(budget: &'a std::sync::Arc<MemoryBudget>, allocation: &'a rtdb_budget::allocation::AllocationScope) -> EvalContext<'a> {
        EvalContext {
            budget,
            allocation,
            cancellation: &NeverCancelled,
            statement_instant: StatementInstant::pinned(rtdb_value::instant_text::Instant::new(0, 0).unwrap()),
            timezone: rtdb_value::zone::ZoneId::utc(),
            entropy: &UnsupportedEntropy,
            names: &EmptyCatalogNames,
            principal: "test",
            database: "xtdb",
            search_path: &[],
            server_version: "test",
        }
    }

    #[test]
    fn search_plugin_scalars_register_in_function_catalog_and_score_row_locally() {
        let catalog = FunctionCatalogBuilder::with_builtins()
            .register_plugin_scalars(scalar_defs())
            .build()
            .unwrap();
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

        let unit_args = [Value::Utf8("fox fox dog".into()), Value::Utf8("fox".into())];
        let unit_score = eval_search_score(&unit_args, &ctx).unwrap();
        let expected_unit =
            Scorer::new(Query::parse("fox"), Statistics::Unit).bm25_text("fox fox dog");
        assert_eq!(unit_score, Value::F64(expected_unit));

        let supplied_args = [
            Value::Utf8("fox fox dog".into()),
            Value::Utf8("fox".into()),
            Value::I64(100),
            Value::I64(500),
            Value::list(vec![Value::I64(10)]),
        ];
        let supplied_score = eval_search_score(&supplied_args, &ctx).unwrap();
        let expected_supplied =
            Scorer::from_frequencies(Query::parse("fox"), 100, 500, &[10]).bm25_text("fox fox dog");
        assert_eq!(supplied_score, Value::F64(expected_supplied));

        let arg_types = [
            LogicalType::Scalar(ScalarType::Utf8),
            LogicalType::Scalar(ScalarType::Utf8),
        ];
        assert!(matches!(
            catalog.select_scalar(ScalarId::SearchScore, &arg_types).unwrap(),
            Selected::Compute { .. }
        ));
    }
}
