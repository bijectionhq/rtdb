use rtdb_text::Analyzer;
use rtdb_types::{Anomaly, LogicalType as L, Result, ScalarType as S, Value};

use crate::{BuiltinFunction, Expr, FunctionId};

/// Where a search function call names its analyzer: a string literal after its other arguments.
pub fn analyzer_index(name: &FunctionId, arity: usize) -> Option<usize> {
    analyzer_position(name.builtin()?, arity)
}

fn analyzer_position(name: BuiltinFunction, arity: usize) -> Option<usize> {
    use BuiltinFunction::*;
    match (name, arity) {
        (Match | SearchScore | SearchTermMatches, 3)
        | (SearchTerms | SearchLength | SearchTokenCount, 2) => Some(arity - 1),
        (SearchScore, 6) => Some(5),
        _ => None,
    }
}

/// The analyzer a search function call names, the simple one where it names none.
pub fn call_analyzer(name: &FunctionId, args: &[Expr]) -> Result<Analyzer> {
    match analyzer_index(name, args.len()).map(|index| &args[index]) {
        None => Ok(Analyzer::Simple),
        Some(Expr::Literal(Value::Utf8(analyzer))) => Analyzer::require(analyzer),
        Some(_) => Err(Anomaly::incorrect("xtdb.expression/type-error",
            format!("The analyzer argument to `{name}` must be a string literal"))),
    }
}

pub(crate) fn signature(name: &str, arguments: &[L]) -> Option<Result<L>> {
    let result = match name {
        "match" => L::Scalar(S::Bool),
        "search_score" => L::Scalar(S::F64),
        "search_length" | "search_token_count" => L::Scalar(S::I64).maybe(),
        "search_corpus_fingerprint" => L::Scalar(S::Binary),
        "search_terms" => L::list(L::Scalar(S::Utf8)),
        "search_term_matches" => L::list(L::Scalar(S::Bool)).maybe(),
        _ => return None,
    };
    Some((|| {
        let arity = analyzer_position(BuiltinFunction::resolve(name).expect("known search function"), arguments.len()).unwrap_or(arguments.len());
        if let Some(analyzer) = arguments.get(arity)
            && *analyzer != L::Null && !analyzer.legs().contains(&L::Scalar(S::Utf8))
        {
            return Err(Anomaly::incorrect("xtdb.expression/type-error", format!("The analyzer argument to `{name}` must be a string")));
        }
        let query = match (name, &arguments[..arity]) {
            ("search_length" | "search_token_count", [_]) | ("search_corpus_fingerprint", [_, _]) => None,
            ("search_terms", [query]) => Some(query),
            ("match" | "search_score" | "search_term_matches", [_, query]) => Some(query),
            ("search_score", [_, query, _, _, _]) => Some(query),
            _ => {
                return Err(Anomaly::incorrect(
                    "xtdb/invalid-function-arity",
                    format!("Wrong argument count for {name}: {}", arguments.len()),
                ));
            }
        };
        if let Some(query) = query
            && *query != L::Null
            && !query.legs().contains(&L::Scalar(S::Utf8))
        {
            return Err(Anomaly::incorrect(
                "xtdb.expression/type-error",
                format!("The query argument to `{name}` must be a string"),
            ));
        }
        Ok(
            if arguments
                .iter()
                .any(|argument| argument.legs().contains(&L::Null))
            {
                result.maybe()
            } else {
                result
            },
        )
    })())
}
