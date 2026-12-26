//! The codes of a failure that belongs to a row.
//!
//! A failure of a row counts only where the answer needs the value ([`crate::row_failure`]). Only the codes of this list are of
//! one: a value that a function or a cast refuses, or a form of it that is not supported. Every other code is the engine's or
//! the statement's and stops the query, a new one too until it is listed here.

use rtdb_value::error::{Anomaly, Code, Result};

use crate::row_failure::{self, Scope, failure_scope};

/// Whether `failure` says that an expression has no value for a row, and nothing of the query.
pub fn is_of_a_row(failure: &Anomaly) -> bool {
    matches!(failure_scope(&failure.kind, failure.code.name, &NAMES), Scope::Row)
}

/// What an expression gave for a row: its value, or the failure of the row. A failure that stops the query is the outer error.
pub fn of_a_row<T>(read: Result<T>) -> Result<Result<T>> {
    match read {
        Ok(value) => Ok(Ok(value)),
        Err(failure) => row_failure::place_failure(failure_scope(&failure.kind, failure.code.name, &NAMES), failure),
    }
}

const OF_A_ROW: &[Code] = &[
    // Numbers.
    rtdb_value::errors::OVERFLOW_ERROR,
    rtdb_value::errors::NUMBER_FORMAT,
    rtdb_value::errors::INVALID_DECIMAL,
    rtdb_value::errors::UNSIGNED_RANGE,
    rtdb_columnar::errors::DECIMAL_PRECISION,
    crate::errors::DIVISION_BY_ZERO,
    crate::errors::DECIMAL_PRECISION_UNSUPPORTED,
    crate::errors::UNSUPPORTED_PRECISION,
    // Dates, times and intervals.
    rtdb_value::errors::DATE_OUT_OF_RANGE,
    rtdb_value::errors::DATE_TIME_PARSE,
    rtdb_value::errors::INVALID_DATE,
    rtdb_value::errors::INVALID_DATE_TIME,
    rtdb_value::errors::INVALID_INSTANT,
    rtdb_value::errors::INVALID_TIME,
    rtdb_value::errors::INVALID_TIMESTAMP,
    rtdb_value::errors::INVALID_TIMEZONE,
    rtdb_value::errors::INVALID_TEMPORAL_RANGE,
    rtdb_value::errors::INTERVAL_MONTHS_UNCOMPARABLE,
    rtdb_value::errors::INTERVAL_UNITS_DIFFER,
    rtdb_value::errors::TEMPORAL_TEXT,
    rtdb_value::errors::TIME_OVERFLOW,
    rtdb_value::errors::ZONE_TIME_OVERFLOW,
    crate::errors::INVALID_TIMEZONE,
    crate::errors::INVALID_TEMPORAL_STRING,
    crate::errors::INVALID_FIELD,
    crate::errors::INVALID_INTERVAL,
    crate::errors::INVALID_INTERVAL_STRING,
    crate::errors::INVALID_INTERVAL_UNITS,
    crate::errors::INVALID_INTERVAL_PRECISION,
    crate::errors::INVALID_INTERVAL_FRACTIONAL_PRECISION,
    crate::errors::INVALID_FRACTIONAL_PRECISION,
    crate::errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS,
    crate::errors::NON_LITERAL_INTERVAL_METADATA,
    crate::errors::INVALID_PERIOD,
    crate::errors::INVALID_SLEEP_DURATION,
    // Casts, and values that a function has no overload for.
    crate::errors::CAST_ERROR,
    crate::errors::INVALID_CAST,
    crate::errors::UNSUPPORTED_CAST,
    crate::errors::ATTEMPTING_TO_CAST_INT_TO_MULTI_FIELD_INTERVAL,
    crate::errors::FUNCTION_TYPE_MISMATCH,
    crate::errors::INVALID_ARGUMENT,
    rtdb_pg_codec::errors::INVALID_COLUMN_VALUE,
    // Names that a value holds.
    rtdb_value::errors::INVALID_ENTITY_ID,
    rtdb_value::errors::INVALID_KEYWORD,
    rtdb_value::errors::INVALID_URI,
    rtdb_value::errors::TYPE_RENDERING,
    crate::errors::UNKNOWN_PROCEDURE,
    crate::errors::UNKNOWN_RELATION,
    crate::errors::UNSUPPORTED_SETTING,
    // Text, patterns and searches.
    crate::errors::INVALID_FORMAT,
    crate::errors::NEGATIVE_SUBSTRING_LENGTH,
    crate::errors::INVALID_FLAG,
    crate::errors::INVALID_PATTERN,
    crate::errors::INVALID_REPLACEMENT,
    crate::errors::PATTERN_LIMIT,
    crate::errors::REGEX_LIMIT,
    crate::errors::UNSUPPORTED_CALL_OPTION,
    crate::errors::UNSUPPORTED_CONSTRUCT,
    crate::errors::INVALID_ESCAPE_SEQUENCE,
    crate::errors::RANK_BOUND,
    crate::errors::REQUIRES_INDEX,
    rtdb_text::errors::INVALID_SEARCH_QUERY,
    rtdb_text::errors::UNKNOWN_ANALYZER,
    // Lists, sets, maps, vectors and shapes.
    crate::errors::ARRAY_DIMENSION_ERROR,
    crate::errors::ARRAY_ELEMENT_ERROR,
    crate::errors::SET_EQUALITY,
    crate::errors::COMPONENT,
    crate::errors::DIMENSIONS,
    crate::errors::TYPE,
    crate::errors::ZERO_NORM,
    rtdb_value::errors::INVALID_GEOMETRY,
    crate::errors::UNSUPPORTED,
];

/// Project the typed declarations once, without an allocation on a failing row.
#[allow(clippy::indexing_slicing, reason = "Both arrays have the same compile-time length.")]
const NAMES: [&str; OF_A_ROW.len()] = {
    let mut names = [""; OF_A_ROW.len()];
    let mut index = 0;
    while index < OF_A_ROW.len() {
        names[index] = OF_A_ROW[index].name;
        index += 1;
    }
    names
};

#[cfg(test)]
#[test]
fn eligibility_requires_the_exact_name_and_kind_even_at_the_end_of_the_list() {
    assert!(NAMES.iter().copied().eq(OF_A_ROW.iter().map(|code| code.name)));
    let row = crate::errors::DIVISION_BY_ZERO;
    let other = crate::errors::CAST_ERROR;
    assert_eq!(failure_scope(&row.kind, row.name, &[]), Scope::Statement);
    assert_eq!(failure_scope(&row.kind, row.name, &[other.name]), Scope::Statement);
    assert_eq!(failure_scope(&row.kind, row.name, &[other.name, row.name]), Scope::Row);
    assert_eq!(failure_scope(&crate::errors::CANCELLED.kind, row.name, &NAMES), Scope::Statement);
    assert_eq!(failure_scope(&rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED.kind, row.name, &NAMES), Scope::Statement);
}

#[cfg(test)]
#[test]
fn only_row_errors_remain_inside_the_result_and_diagnostics_are_unchanged() {
    use rtdb_value::error::{IncorrectKind, Kind, LimitKind};

    let row = Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "dividing this row");
    let cancelled = Anomaly::from_code(crate::errors::CANCELLED, "cancelled at this row");
    let memory = Anomaly::from_code(rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED, "no room");
    let limit = Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget));
    assert_eq!(row_failure::scope(&limit, true), Scope::Statement);
    assert_eq!(row_failure::scope(&row.kind, false), Scope::Statement);
    assert_eq!(of_a_row(Ok(7)), Ok(Ok(7)));
    assert_eq!(of_a_row::<i32>(Err(row.clone())), Ok(Err(row)));
    for stop in [cancelled, memory] {
        assert_eq!(row_failure::scope(&stop.kind, true), Scope::Statement);
        assert_eq!(of_a_row::<i32>(Err(stop.clone())), Err(stop));
    }
}

#[cfg(test)]
#[test]
fn only_a_listed_code_is_of_a_row_and_no_listed_one_stops_the_query() {
    for code in OF_A_ROW {
        assert!(is_of_a_row(&Anomaly::from_code(code.clone(), "refused")), "{}", code.name);
        assert_eq!(OF_A_ROW.iter().filter(|other| other.name == code.name).count(), 1, "{}", code.name);
    }
    for code in [
        rtdb_columnar::errors::ARRAY_LAYOUT, rtdb_columnar::errors::RTDB_INVALID_ARROW, rtdb_columnar::errors::BATCH_STATE,
        rtdb_columnar::errors::TIMESTAMP_RANGE, rtdb_columnar::errors::NULL_MAP_KEY,
        rtdb_columnar::errors::COLUMN_TYPE_MISMATCH, rtdb_columnar::errors::RTDB_COLUMN_SIZE, rtdb_columnar::errors::COLUMN_SIZE,
        rtdb_value::errors::VALUE_SIZE_OVERFLOW, rtdb_budget::errors::UNDERSIZED_RESERVATION, rtdb_budget::errors::RESERVATION_BUDGET,
        rtdb_budget::errors::RESERVATION_BACKING, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED, rtdb_budget::errors::READ_OVER_MEMORY,
        crate::errors::NO_ENTROPY, crate::errors::CANCELLED,
    ] {
        assert!(!is_of_a_row(&Anomaly::from_code(code.clone(), "stopped")), "{}", code.name);
    }
}
