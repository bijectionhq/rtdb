use super::*;

fn window() -> JoinWindow {
    JoinWindow {
        columns: vec![TupleColumn { relation: 0, field: "price".into() }],
        partition_by: vec![], order: vec![JoinOrder { output: 0, descending: true }],
        op: WindowOp::Rank { per_partition_limit: Some(1) },
    }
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
