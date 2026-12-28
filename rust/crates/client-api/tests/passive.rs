#![forbid(unsafe_code)]

use rtdb_client_api::changes::whole::coalesce;
use rtdb_schema::model::{ColumnRules, ColumnType, MAX_VECTOR_DIMS};

#[test]
fn overlapping_interests_preserve_copies_within_one_selection() {
    assert_eq!(coalesce([(1, 7, 'a'), (1, 7, 'a'), (2, 7, 'a'), (2, 7, 'b')]), ['a', 'a', 'b']);
}

#[test]
fn vector_declarations_use_the_public_dimension_limit() {
    assert!(ColumnType::Vector { dims: MAX_VECTOR_DIMS }.valid());
    assert!(!ColumnType::Vector { dims: MAX_VECTOR_DIMS + 1 }.valid());
}
