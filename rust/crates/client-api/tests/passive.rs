#![forbid(unsafe_code)]

use rtdb_client_api::{
    changes::whole::coalesce,
    model::{ColumnType, MAX_VECTOR_DIMS},
    operators::{
        AggregateMerger, MergedAggregate,
        algebra::{AccessPredicate, ValidTime},
        planning::{AccessClass, IndexShape, JoinOrderRequest, JoinOrderStep, JoinOrderTarget},
        workspace::{Account, Admission, Workspace},
    },
    publication::{Relation, history::{Cursor, History, Loss, Refusal, Resume}, observation::{encode, from_wire}},
    query::{AggregateFragment, Shape, equijoin::Mode},
};
use std::num::NonZeroUsize;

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
fn an_operator_hold_and_its_sibling_share_the_request_limit() {
    let account = Account::new(8);
    let sibling = account.hold(3).unwrap();
    let mut operator = account.empty_hold().into_admission();
    operator.charge(5).unwrap();
    assert!(operator.charge(1).is_err());
    assert_eq!(account.charged(), 8);
    drop(operator);
    assert_eq!(account.charged(), 3);
    sibling.release();
    assert_eq!(account.charged(), 0);
}

#[test]
fn rejected_fragment_preserves_the_count_and_the_callers_charge() {
    let mut budget = Workspace::new(8);
    budget.charge(6).unwrap();
    let shape = Shape::CompleteCount;
    let mut merger = AggregateMerger::new(&shape).unwrap();
    merger.push(AggregateFragment::Count(7), &mut budget).unwrap();
    assert!(merger.push(AggregateFragment::Groups(Vec::new()), &mut budget).is_err());
    merger.push(AggregateFragment::Count(5), &mut budget).unwrap();
    assert_eq!(merger.finish(), MergedAggregate::Count(12));
    assert_eq!(budget.charged(), 6);
}

#[test]
fn join_order_respects_parent_steps_and_redaction_keeps_the_access_class() {
    let step = |parent| JoinOrderStep {
        parents: vec![parent],
        commutes: true,
        mode: Mode::Inner,
        unique: true,
        right_admission: AccessPredicate::PUBLIC,
        right_valid_time: ValidTime::Atemporal,
        staged: false,
        base_key_column: None,
        target: JoinOrderTarget::Materialized {
            rows: 4, distinct_keys: Some(4), max_key_fanout: Some(1), index_shape: IndexShape::MaterializedKeyed,
        },
    };
    let plan = JoinOrderRequest {
        base_table: None,
        base_admission: AccessPredicate::PUBLIC,
        base_valid_time: ValidTime::Atemporal,
        base_staged: false,
        allow_cost_alternatives: true,
        steps: vec![step(0), step(1)],
    }.plan().unwrap();
    assert_eq!(plan.order, vec![0, 1]);
    assert!(plan.explain.detail.is_some());
    let redacted = plan.explain.redacted();
    assert_eq!((redacted.access, redacted.exact), (AccessClass::None, true));
    assert_eq!((redacted.rows_examined, redacted.bytes_read, redacted.detail), (None, None, None));
}

#[test]
fn a_retired_cursor_needs_a_baseline_and_another_scope_is_refused() {
    let scope = Relation { table: "app.items".into(), place: vec![1] };
    let cursor = Cursor { scope, sequence: 0, cut: 4 };
    let prior = from_wire(&encode(&cursor).unwrap()).unwrap();
    let mut history = History::<_, _, ()>::new(cursor, NonZeroUsize::MIN);
    assert!(matches!(history.resume(&prior), Ok(Resume::Current)));
    history.reset(5, Loss::Retired).unwrap();
    assert!(matches!(history.resume(&prior), Ok(Resume::Baseline(Loss::Retired))));
    let mut other = prior;
    other.scope.place = vec![2];
    assert!(matches!(history.resume(&other), Err(Refusal::Scope)));
}
