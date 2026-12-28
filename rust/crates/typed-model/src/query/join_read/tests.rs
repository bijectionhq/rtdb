use super::*;

fn window() -> JoinWindow {
    JoinWindow {
        columns: vec![TupleColumn { relation: 0, field: "price".into() }],
        partition_by: vec![], order: vec![JoinOrder { output: 0, descending: true }],
        op: WindowOp::Rank { per_partition_limit: Some(1) },
    }
}

#[test]
fn row_bound_precedes_column_bound_and_rank_counts_toward_width() {
    use join_read_step::{AnswerBound, answer_bounds_step, rank_step, window_width_step};
    assert!(matches!(answer_bounds_step(0, 1, 0, 1), Err(AnswerBound::Rows)));
    assert!(matches!(answer_bounds_step(2, 1, 1, 1), Err(AnswerBound::Rows)));
    assert!(answer_bounds_step(1, 1, window_width_step(1, false), 1).is_ok());
    assert!(matches!(answer_bounds_step(1, 1, window_width_step(1, true), 1), Err(AnswerBound::Columns)));
    assert_eq!(window_width_step(usize::MAX, true), usize::MAX);
    assert_eq!(rank_step(true, 7, 32), Some((7, 32)));
    assert_eq!(rank_step(false, 7, 32), None);
}

#[test]
fn rank_is_an_answer_column_only() {
    assert_eq!(JoinOutput::Window(window()).width(), 2);
    assert_eq!(JoinOutput::Window(JoinWindow { op: WindowOp::Deduplicate, ..window() }).width(), 1);
    assert!(window().check().is_ok());
    for bad in [
        JoinWindow { columns: vec![], ..window() },
        JoinWindow { columns: [window().columns, window().columns].concat(), ..window() },
        JoinWindow { partition_by: vec![1], ..window() },
        JoinWindow { partition_by: vec![0, 0], ..window() },
        JoinWindow { order: vec![JoinOrder { output: 1, descending: false }], ..window() },
        JoinWindow { op: WindowOp::Rank { per_partition_limit: Some(0) }, ..window() },
    ] {
        assert_eq!(bad.check().unwrap_err().code, INVALID_PREDICATE);
    }
}
