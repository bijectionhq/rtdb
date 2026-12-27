use super::{MemoryDatabase, Value, apply, complete, definition, put, table};
use crate::memory::relations::{Equality, Plan, Scan, Source};
use rtdb_typed_model::{filter::{Column, Compare, Filter}, query::{join_chain::TupleColumn, Measure, MeasureFragment}};
use rtdb_typed_engine::workspace::Account;

fn notes() -> MemoryDatabase {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition(), put(1, "b", b"first"), put(2, "a", b"second"), put(3, "a", b"third")]);
    db
}

fn scan(source: Source<'_>) -> Scan<'_> {
    Scan { source, filter: None, columns: ["body".into()].into() }
}

#[test]
fn scoped_prefix_filters_before_truncation_and_releases_retained_output() {
    let db = notes();
    let account = Account::default();
    let plan = Plan::new(Vec::new()).unwrap();
    let mut input = scan(Source::Table(table()));
    input.filter =
        Some(Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("a".into()) });
    let places = [b"one".to_vec()].into();
    let rows = complete(db.statement(places, account.clone()).execute(&plan, vec![input], Some(1))).unwrap();
    assert_eq!(rows.rows().len(), 1);
    assert_eq!(rows.rows()[0]["0.body"], Value::Utf8("a".into()));
    assert!(account.charged() > 0);
    drop(rows);
    assert_eq!(account.charged(), 0);
    let empty = db.statement(Default::default(), account.clone());
    let rows = complete(empty.execute(&plan, vec![scan(Source::Table(table()))], None)).unwrap();
    assert!(rows.rows().is_empty());
}

#[test]
fn view_reuse_requires_the_same_scope_family_and_live_cut() {
    let mut db = notes();
    let other = notes();
    let account = Account::default();
    let places = || [b"one".to_vec()].into();
    let view = complete(db.statement(places(), account.clone()).detail(table(), None, ["body".into()].into())).unwrap();
    let plan = Plan::new(Vec::new()).unwrap();
    let view_rows = |db: &MemoryDatabase, places| {
        let statement = db.statement(places, Account::default());
        complete(statement.execute(&plan, vec![scan(Source::View(&view))], None))
    };
    assert_eq!(view_rows(&db, places()).unwrap().rows().len(), 3);
    assert!(view_rows(&db, Default::default()).is_err());
    assert!(view_rows(&other, places()).is_err());
    apply(&mut db, 2, vec![put(4, "c", b"fourth")]);
    assert!(view_rows(&db, places()).is_err());
    drop(view);
    assert_eq!(account.charged(), 0);
}

#[test]
fn inner_pairs_fold_with_multiplicity_and_share_one_fallible_workspace() {
    let db = notes();
    let edge = |from| Equality { left: TupleColumn { relation: from, field: "body".into() }, right: "body".into() };
    assert!(Plan::new(vec![edge(1)]).is_err());
    let plan = Plan::new(vec![edge(0), edge(1)]).unwrap();
    let run = |account| {
        let statement = db.statement([b"one".to_vec()].into(), account);
        let inputs = (0..3).map(|_| scan(Source::Table(table()))).collect();
        complete(statement.aggregate(&plan, inputs, &[], &[Measure::Count]))
    };
    let account = Account::default();
    let groups = run(account.clone()).unwrap();
    assert_eq!(groups.groups().len(), 1);
    assert_eq!(groups.groups()[0].measures, vec![MeasureFragment::Value(Value::Int64(9))]);
    drop(groups);
    assert_eq!(account.charged(), 0);
    let small = Account::new(1);
    assert!(run(small.clone()).is_err());
    assert_eq!(small.charged(), 0);
}

#[test]
fn residual_is_applied_to_the_last_partner_before_grouping() {
    use crate::memory::relations::Expression;
    use rtdb_typed_model::{model::ColumnType, query::tuple_expr::{ScalarExpr, ScalarOp}};

    let db = notes();
    let account = Account::default();
    let plan = Plan::new(vec![Equality {
        left: TupleColumn { relation: 0, field: "body".into() }, right: "body".into(),
    }]).unwrap();
    let predicate = |name: &str| Expression::bind(
        ScalarExpr::Apply {
            op: ScalarOp::Eq,
            args: vec![ScalarExpr::Column(name.into()), ScalarExpr::Literal(Value::Utf8("a".into()))],
        },
        |_| Some(ColumnType::Utf8),
    ).unwrap();
    let statement = || db.statement([b"one".to_vec()].into(), account.clone());
    let inputs = || vec![scan(Source::Table(table())), scan(Source::Table(table()))];
    let groups = complete(
        statement().with_residual(predicate("1.body")).unwrap().aggregate(&plan, inputs(), &[], &[Measure::Count]),
    ).unwrap();
    assert_eq!(groups.column(0).unwrap().as_slice(), [Value::Int64(4)]);
    drop(groups);
    assert_eq!(account.charged(), 0);
    let no_join = Plan::new(Vec::new()).unwrap();
    let filtered = statement().with_residual(predicate("0.body")).unwrap();
    assert!(complete(filtered.execute(&no_join, vec![scan(Source::Table(table()))], Some(1))).is_err());
    assert_eq!(account.charged(), 0);
}
