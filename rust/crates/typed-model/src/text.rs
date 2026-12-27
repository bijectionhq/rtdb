use crate::model::{F64, Row, Value};
use rtdb_text::query::Query;

pub fn rank_prefix<'a>(score: F64, id: &'a [u8], place: &'a [u8]) -> (std::cmp::Reverse<F64>, &'a [u8], &'a [u8]) {
    (std::cmp::Reverse(score), id, place)
}

pub fn document<'a>(row: &'a Row, column: &str) -> Option<&'a str> {
    match row.columns.get(column) {
        Some(Value::Utf8(text)) => Some(text.as_str()),
        _ => None,
    }
}

/// A missing document contributes zero tokens to the corpus, but never a hit.
/// An actual empty string can match a query with only negated operands.
pub fn matches_document(query: &Query, text: Option<&str>) -> bool {
    text.is_some_and(|text| query.matches_text(text))
}
