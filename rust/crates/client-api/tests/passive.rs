#![forbid(unsafe_code)]

use rtdb_client_api::{changes::whole::coalesce, query::{count_contributors::{Position, admits_page}, row_admission_step::total_answer_valid}};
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

#[test]
fn a_caller_admits_a_contributor_page_by_the_public_contract() {
    let position = |key: &[u8], delivered| Position { key: key.to_vec(), valid_from: 0, delivered };
    let admits = |after: Option<&Position>, page: &[&[u8]], next: Option<&Position>| {
        admits_page(3, after, page, next, |key| (key.to_vec(), 0))
    };
    let second = position(b"b", 2);
    assert!(admits(None, &[b"a", b"b"], Some(&second)));
    assert!(admits(Some(&second), &[b"c"], None));
    assert!(!admits(Some(&second), &[b"b"], None));
    assert!(!admits(None, &[b"a", b"b"], None));
    assert!(!admits(None, &[b"a", b"b"], Some(&position(b"b", 1))));
}

#[test]
fn a_total_of_no_rows_has_no_sum_by_the_public_contract() {
    assert!(total_answer_valid(0, true));
    assert!(!total_answer_valid(0, false));
}
