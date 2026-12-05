use rtdb_text::Analyzer;
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType as L, ScalarType as S}, value::Value};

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

pub(crate) fn search_type(function: BuiltinFunction, arguments: &[L]) -> Result<L> {
    use BuiltinFunction::*;
    let result = match function {
        Match => L::Scalar(S::Bool),
        SearchScore => L::Scalar(S::F64),
        SearchLength | SearchTokenCount => L::Scalar(S::I64).maybe(),
        SearchCorpusFingerprint => L::Scalar(S::Binary),
        SearchTerms => L::list(L::Scalar(S::Utf8)),
        SearchTermMatches => L::list(L::Scalar(S::Bool)).maybe(),
        _ => unreachable!("search signature"),
    };
    if let Some(analyzer) = analyzer_position(function, arguments.len()).map(|index| &arguments[index])
        && *analyzer != L::Null && !analyzer.legs().contains(&L::Scalar(S::Utf8))
    {
        return Err(Anomaly::incorrect("xtdb.expression/type-error", format!("The analyzer argument to `{function}` must be a string")));
    }
    let query_index = match function {
        SearchTerms => Some(0),
        Match | SearchScore | SearchTermMatches => Some(1),
        SearchLength | SearchTokenCount | SearchCorpusFingerprint => None,
        _ => unreachable!("search signature"),
    };
    let query = query_index.map(|index| &arguments[index]);
    if let Some(query) = query
        && *query != L::Null
        && !query.legs().contains(&L::Scalar(S::Utf8))
    {
        return Err(Anomaly::incorrect(
            "xtdb.expression/type-error",
            format!("The query argument to `{function}` must be a string"),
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
}
