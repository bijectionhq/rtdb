mod support;


use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, JoinKind, Relation, RelationNode, Schema};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType, TimeUnit}, value::Value}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

fn zoned_context(timezone: &str, join_build_rows: i64) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 26), Timestamp(0), timezone, rtdb_domain::scope::ScopeFilter::Database,
        QueryOptions { join_build_rows, batch_rows: 1, ..Default::default() }, &CancellationToken::new()).unwrap()
}

#[tokio::test]
async fn an_equijoin_matches_keys_the_session_zone_places_at_one_instant() {
    let timestamp = |value, unit, zone: Option<&str>| Value::timestamp(value, unit, zone.map(str::to_owned)).unwrap();
    for (zone, left, right, equal) in [
        ("Asia/Tokyo", Value::DateDay(20_454), timestamp(1_767_193_200, TimeUnit::Second, Some("UTC")), true),
        ("Asia/Tokyo", timestamp(1_767_225_600, TimeUnit::Second, None), timestamp(1_767_193_200, TimeUnit::Second, Some("UTC")), true),
        // New York skipped 02:30 on 2026-03-08. It resolves to the instant of 03:30 but sits just before the transition,
        // so it equals no instant, while 03:30 equals its own.
        ("America/New_York", timestamp(1_772_937_000, TimeUnit::Second, None), timestamp(1_772_955_000, TimeUnit::Second, Some("UTC")), false),
        ("America/New_York", timestamp(1_772_940_600, TimeUnit::Second, None), timestamp(1_772_955_000, TimeUnit::Second, Some("UTC")), true),
        ("UTC", timestamp(1_835_899_331_714_642_000, TimeUnit::Nanosecond, Some("UTC")), timestamp(1_835_899_331_714_642, TimeUnit::Microsecond, Some("UTC")), true),
        ("UTC", Value::Uri("http://example.test/a".into()), Value::Uri("HTTP://EXAMPLE.test/a".into()), true),
    ] {
        let scalar = |value: &Value| { let LogicalType::Scalar(ty) = value.logical_type() else { unreachable!() }; ty };
        let first = typed_rows(0, &[scalar(&left)], vec![vec![left.clone()]]);
        let second = typed_rows(1, &[scalar(&right)], vec![vec![right.clone()], vec![Value::Null]]);
        let key = Expr::binary(BinaryOp::Eq, first.schema().fields()[0].expression(), second.schema().fields()[0].expression());
        let met = usize::from(equal);
        for (kind, rows) in [(JoinKind::Inner, met), (JoinKind::Semi, met), (JoinKind::Anti, 1 - met)] {
            for join_build_rows in [i64::MAX, 1] {
                let context = zoned_context(zone, join_build_rows);
                let query = join(first.clone(), second.clone(), kind, key.clone());
                assert_eq!(collect(&query, &context).await.unwrap().len(), rows, "{kind:?} {left:?} = {right:?} in {zone}");
                support::assert_spill_released(|| context.spill_bytes()).await;
            }
        }
    }
}

#[tokio::test]
async fn an_equijoin_and_its_residual_compare_two_local_times_as_stored() {
    let local = |value| Value::timestamp(value, TimeUnit::Second, None).unwrap();
    // New York skipped 02:30 and 02:45 on 2026-03-08. Samoa skipped the first of the two dates.
    for (zone, earlier, later) in [
        ("America/New_York", local(1_772_937_000), local(1_772_940_600)),
        ("America/New_York", local(1_772_937_900), local(1_772_939_700)),
        ("Pacific/Apia", Value::DateDay(15_338), Value::DateDay(15_339)),
    ] {
        let scalar = |value: &Value| { let LogicalType::Scalar(ty) = value.logical_type() else { unreachable!() }; ty };
        let ty = scalar(&earlier);
        let left = residual_input(0, ty.clone(), vec![earlier.clone()]);
        let right = residual_input(3, ty, vec![earlier, later]);
        let column = |input: &Arc<Relation>, position: usize| input.schema().fields()[position].expression();
        let payloads = |op| Expr::binary(op, column(&left, 1), column(&right, 1));
        let keyed = |op| Expr::binary(BinaryOp::And, Expr::binary(BinaryOp::Eq, column(&left, 0), column(&right, 0)), payloads(op));
        for (condition, expected) in [
            (payloads(BinaryOp::Eq), vec![0]), (keyed(BinaryOp::Eq), vec![0]), (keyed(BinaryOp::NotEq), vec![1]),
            (keyed(BinaryOp::Lt), vec![1]), (keyed(BinaryOp::GtEq), vec![0]),
        ] {
            for join_build_rows in [i64::MAX, 1] {
                let context = zoned_context(zone, join_build_rows);
                let query = join(left.clone(), right.clone(), JoinKind::Inner, condition.clone());
                let positions: Vec<_> = collect(&query, &context).await.unwrap().into_iter().map(|row| row[5].clone()).collect();
                assert_eq!(positions, expected.iter().map(|position| Value::I64(*position)).collect::<Vec<_>>(), "{condition:?} in {zone}");
                support::assert_spill_released(|| context.spill_bytes()).await;
            }
        }
    }
}

fn context(cancel: &CancellationToken) -> Arc<QueryContext> {
    join_context(cancel, i64::MAX)
}

fn join_context(cancel: &CancellationToken, join_build_rows: i64) -> Arc<QueryContext> {
    hosted_join_context(rtdb_query::QueryHost::detached(), cancel, join_build_rows)
}

fn hosted_join_context(host: rtdb_query::QueryHost, cancel: &CancellationToken, join_build_rows: i64) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::hosted(catalog, host, rtdb_query::Observation::unobserved(), rtdb_query::ReadSettings::at(Timestamp(0), "UTC", rtdb_query::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)), MemoryBudget::new(1 << 26), QueryOptions { join_build_rows, batch_rows: 1, ..Default::default() }, cancel, cancel).unwrap()
}
fn numbers(id: u32, name: &str, values: &[i64]) -> Arc<Relation> {
    let field = Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
    Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Values { rows: values.iter().map(|value| vec![Expr::Literal(Value::I64(*value))]).collect() }).unwrap())
}
fn join(left: Arc<Relation>, right: Arc<Relation>, kind: JoinKind, condition: Expr) -> PreparedQuery {
    let schema = match kind {
        JoinKind::Left | JoinKind::Single => left.schema().concat(&right.schema().nullable().unwrap()).unwrap(),
        JoinKind::Right => left.schema().nullable().unwrap().concat(right.schema()).unwrap(),
        JoinKind::Full => left.schema().nullable().unwrap().concat(&right.schema().nullable().unwrap()).unwrap(),
        JoinKind::Semi | JoinKind::Anti => left.schema().clone(),
        _ => left.schema().concat(right.schema()).unwrap(),
    };
    PreparedQuery::new(Arc::new(Relation::new(schema, RelationNode::Join { left, right, kind, condition: Some(condition) }).unwrap())).unwrap()
}
async fn collect(query: &PreparedQuery, context: &Arc<QueryContext>) -> Result<Vec<Vec<Value>>> {
    let mut cursor = query.execute(Arc::clone(context), vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() {
            rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok(rows)
}

/// `values`, of which the plan does not say how many `kept` leaves.
fn kept(id: u32, values: &[i64], kept: bool) -> Arc<Relation> {
    let input = numbers(id, "v", values);
    let limit = Expr::Literal(Value::I64(if kept { i64::MIN } else { i64::MAX }));
    let predicate = Expr::binary(BinaryOp::Gt, input.schema().fields()[0].expression(), limit);
    Arc::new(input.filter(predicate).unwrap())
}

#[tokio::test]
async fn a_key_that_fails_fails_the_join_only_when_the_other_side_has_a_row() {
    let column = |input: &Arc<Relation>| input.schema().fields()[0].expression();
    let inverse = |input: &Arc<Relation>| Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), column(input));
    // The rows of each kind when only the left side has rows, and when only the right side has.
    for (kind, of_left, of_right) in [
        (JoinKind::Inner, 0, 0), (JoinKind::Left, 3, 0), (JoinKind::Right, 0, 3), (JoinKind::Full, 3, 3),
        (JoinKind::Semi, 0, 0), (JoinKind::Anti, 3, 0), (JoinKind::Single, 3, 0),
    ] {
        // The second limit makes a build side of three rows spill.
        for join_build_rows in [i64::MAX, 1] {
            for (left_fails, rows) in [(true, of_left), (false, of_right)] {
                let context = join_context(&CancellationToken::new(), join_build_rows);
                let plan = |other: bool| {
                    let left = kept(0, &[1, 0, 1], left_fails || other);
                    let right = kept(1, &[1, 0, 1], !left_fails || other);
                    let condition = if left_fails { Expr::binary(BinaryOp::Eq, inverse(&left), column(&right)) }
                        else { Expr::binary(BinaryOp::Eq, column(&left), inverse(&right)) };
                    join(left, right, kind, condition)
                };
                assert_eq!(collect(&plan(false), &context).await.unwrap().len(), rows, "{kind:?} {left_fails} {join_build_rows}");
                assert!(collect(&plan(true), &context).await.is_err(), "{kind:?} {left_fails} {join_build_rows}");
                support::assert_spill_released(|| context.spill_bytes()).await;
            }
        }
    }
}

#[tokio::test]
async fn a_side_that_fails_fails_the_join_only_when_a_row_of_the_other_side_asks_for_it() {
    let column = |input: &Arc<Relation>| input.schema().fields()[0].expression();
    let failing = |id: u32| {
        let input = numbers(id, "v", &[1, 1, 0]);
        let inverse = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), column(&input));
        Arc::new(input.filter(Expr::binary(BinaryOp::Gt, inverse, Expr::Literal(Value::I64(0)))).unwrap())
    };
    // Whether the failure of the left side, and of the right side, is held while the other has no row.
    for (kind, of_left, of_right) in [
        (JoinKind::Inner, true, true), (JoinKind::Left, false, true), (JoinKind::Right, true, false), (JoinKind::Full, false, false),
        (JoinKind::Semi, true, true), (JoinKind::Anti, false, true), (JoinKind::Single, false, true),
    ] {
        for join_build_rows in [i64::MAX, 1] {
            for (left_fails, held) in [(true, of_left), (false, of_right)] {
                let context = join_context(&CancellationToken::new(), join_build_rows);
                let plan = |other: bool| {
                    let left = if left_fails { failing(0) } else { kept(0, &[1], other) };
                    let right = if left_fails { kept(1, &[1], other) } else { failing(1) };
                    let condition = Expr::binary(BinaryOp::Eq, column(&left), column(&right));
                    join(left, right, kind, condition)
                };
                let alone = collect(&plan(false), &context).await;
                if held { assert!(alone.unwrap().is_empty(), "{kind:?} {left_fails}"); } else { assert!(alone.is_err(), "{kind:?} {left_fails}"); }
                assert!(collect(&plan(true), &context).await.is_err(), "{kind:?} {left_fails} {join_build_rows}");
                support::assert_spill_released(|| context.spill_bytes()).await;
            }
        }
    }
}

#[tokio::test]
async fn a_key_that_fails_fails_the_join_only_where_every_other_conjunct_is_true() {
    let (left, right) = (kept(0, &[0, 1], true), kept(1, &[1], true));
    let [first, second] = [&left, &right].map(|input| input.schema().fields()[0].expression());
    let inverse = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), first.clone());
    let condition = Expr::binary(BinaryOp::And, Expr::binary(BinaryOp::Eq, first, second.clone()), Expr::binary(BinaryOp::Eq, inverse, second));
    for join_build_rows in [i64::MAX, 0] {
        let context = join_context(&CancellationToken::new(), join_build_rows);
        let rows = collect(&join(left.clone(), right.clone(), JoinKind::Inner, condition.clone()), &context).await.unwrap();
        assert_eq!(rows, [[Value::I64(1), Value::I64(1)]]);
    }
    // LEFT JOIN r ON 1 / l.v = r.v AND l.v < r.v, and the same with a zero on the right, which the zero of the left meets.
    let left = kept(0, &[0, 1, 2], true);
    let divided = |right: &Arc<Relation>, op| Expr::binary(BinaryOp::And,
        Expr::binary(BinaryOp::Eq, Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), left.schema().fields()[0].expression()), right.schema().fields()[0].expression()),
        Expr::binary(op, left.schema().fields()[0].expression(), right.schema().fields()[0].expression()));
    for join_build_rows in [i64::MAX, 0] {
        let context = join_context(&CancellationToken::new(), join_build_rows);
        let right = kept(1, &[-1, 0], true);
        let rows = collect(&join(left.clone(), right.clone(), JoinKind::Left, divided(&right, BinaryOp::Lt)), &context).await.unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|row| row[1] == Value::Null));
        assert!(collect(&join(left.clone(), right.clone(), JoinKind::Left, divided(&right, BinaryOp::LtEq)), &context).await.is_err());
        support::assert_spill_released(|| context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn an_unknown_key_beside_one_that_fails_lets_the_failure_go_and_one_that_fails_too_does_not() {
    let one = || Expr::Literal(Value::I64(1));
    let zero = || Expr::Literal(Value::I64(0));
    let (left, right) = (kept(0, &[0], true), kept(1, &[0], true));
    let [first, second] = [&left, &right].map(|input| input.schema().fields()[0].expression());
    let inverse = |of: &Expr| Expr::binary(BinaryOp::Divide, one(), of.clone());
    let equal = |first: Expr, second: Expr| Expr::binary(BinaryOp::Eq, first, second);
    // NULL for a zero.
    let absent = |of: &Expr| Expr::Case { branches: vec![(equal(of.clone(), zero()), Expr::Literal(Value::Null))], otherwise: Box::new(of.clone()) };
    for (condition, fails) in [
        (Expr::binary(BinaryOp::And, equal(inverse(&first), second.clone()), equal(first.clone(), absent(&second))), false),
        (Expr::binary(BinaryOp::And, equal(inverse(&second), first.clone()), equal(second.clone(), absent(&first))), false),
        (Expr::binary(BinaryOp::And, equal(inverse(&first), second.clone()), equal(first.clone(), second.clone())), true),
        (Expr::binary(BinaryOp::And, equal(inverse(&second), first.clone()), equal(first.clone(), second.clone())), true),
        (Expr::binary(BinaryOp::And, equal(inverse(&first), second.clone()), equal(first.clone(), inverse(&second))), true),
        (Expr::binary(BinaryOp::And, equal(inverse(&first), second.clone()), Expr::binary(BinaryOp::Lt, first.clone(), absent(&second))), false),
    ] {
        for join_build_rows in [i64::MAX, 0] {
            let context = join_context(&CancellationToken::new(), join_build_rows);
            let answer = collect(&join(left.clone(), right.clone(), JoinKind::Full, condition.clone()), &context).await;
            if fails { assert!(answer.is_err(), "{condition:?}"); } else { assert_eq!(answer.unwrap().len(), 2, "{condition:?}"); }
            support::assert_spill_released(|| context.spill_bytes()).await;
        }
    }
}

#[tokio::test]
async fn a_condition_beside_the_keys_fails_the_join_only_where_every_other_conjunct_is_true() {
    let (left, right) = (kept(0, &[0], true), kept(1, &[0], true));
    let [first, second] = [&left, &right].map(|input| input.schema().fields()[0].expression());
    let (one, zero) = (Expr::Literal(Value::I64(1)), Expr::Literal(Value::I64(0)));
    let both = |first: Expr, second: Expr| Expr::binary(BinaryOp::And, first, second);
    let equal = |first: &Expr, second: &Expr| Expr::binary(BinaryOp::Eq, first.clone(), second.clone());
    // NULL for a zero.
    let absent = |of: &Expr| Expr::Case { branches: vec![(equal(of, &zero), Expr::Literal(Value::Null))], otherwise: Box::new(of.clone()) };
    let fails = Expr::binary(BinaryOp::Lt, Expr::binary(BinaryOp::Divide, one, first.clone()), second.clone());
    let unknown = Expr::binary(BinaryOp::Lt, first.clone(), absent(&second));
    for (condition, held) in [
        (both(equal(&first, &second), fails.clone()), false),
        (both(equal(&first, &absent(&second)), fails.clone()), true),
        (both(equal(&first, &second), both(fails.clone(), unknown.clone())), true),
        (both(equal(&first, &second), both(unknown, fails)), true),
    ] {
        for (kind, rows) in [(JoinKind::Inner, 0), (JoinKind::Semi, 0), (JoinKind::Anti, 1), (JoinKind::Left, 1), (JoinKind::Full, 2)] {
            for join_build_rows in [i64::MAX, 0] {
                let context = join_context(&CancellationToken::new(), join_build_rows);
                let answer = collect(&join(left.clone(), right.clone(), kind, condition.clone()), &context).await;
                if held { assert_eq!(answer.unwrap().len(), rows, "{kind:?} {condition:?}"); } else { assert!(answer.is_err(), "{kind:?} {condition:?}"); }
                support::assert_spill_released(|| context.spill_bytes()).await;
            }
        }
    }
}

#[tokio::test]
async fn cached_keys_are_removed_from_matched_and_unmatched_join_outputs() {
    for (kind, expected) in [
        (JoinKind::Inner, vec![vec![Value::I64(1), Value::I64(2)]]),
        (JoinKind::Left, vec![vec![Value::I64(1), Value::I64(2)], vec![Value::I64(3), Value::Null]]),
        (JoinKind::Right, vec![vec![Value::I64(1), Value::I64(2)], vec![Value::Null, Value::I64(5)]]),
        (JoinKind::Full, vec![vec![Value::I64(1), Value::I64(2)], vec![Value::Null, Value::I64(5)], vec![Value::I64(3), Value::Null]]),
        (JoinKind::Semi, vec![vec![Value::I64(1)]]),
        (JoinKind::Anti, vec![vec![Value::I64(3)]]),
    ] {
        let left = numbers(0, "l", &[1, 3]); let right = numbers(1, "r", &[2, 5]);
        let plus = Expr::binary(BinaryOp::Add, left.schema().fields()[0].expression(), Expr::Literal(Value::I64(2)));
        let minus = Expr::binary(BinaryOp::Add, right.schema().fields()[0].expression(), Expr::Literal(Value::I64(1)));
        let query = join(left, right, kind, Expr::binary(BinaryOp::Eq, plus, minus));
        let context = context(&CancellationToken::new());
        assert_eq!(collect(&query, &context).await.unwrap(), expected, "{kind:?}");
        support::assert_spill_released(|| context.spill_bytes()).await; assert_eq!(context.memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn a_build_key_that_fails_fails_no_join_without_a_probe_row() {
    let left = numbers(0, "l", &[0]); let right = numbers(1, "r", &[]);
    let key = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), left.schema().fields()[0].expression());
    let condition = Expr::binary(BinaryOp::Eq, key, right.schema().fields()[0].expression());
    let context = context(&CancellationToken::new());
    assert!(collect(&join(left, right, JoinKind::Inner, condition), &context).await.unwrap().is_empty());
    support::assert_spill_released(|| context.spill_bytes()).await; assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn a_true_pair_of_a_semi_or_an_anti_join_lets_the_failure_of_another_pair_go() {
    // Beside the left row 1, the condition fails for 1, is true for 2 and false for 0.
    for (candidates, matched) in [(&[1, 2][..], Some(true)), (&[2, 1], Some(true)), (&[0, 1, 2], Some(true)), (&[0], Some(false)), (&[0, 1], None), (&[1, 0], None)] {
        for (kind, kept_if) in [(JoinKind::Semi, true), (JoinKind::Anti, false)] {
            let left = numbers(0, "l", &[1]); let right = numbers(1, "r", candidates);
            let sum = Expr::binary(BinaryOp::Add, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
            let quotient = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), Expr::binary(BinaryOp::Subtract, sum, Expr::Literal(Value::I64(2))));
            let condition = Expr::binary(BinaryOp::Gt, quotient, Expr::Literal(Value::I64(0)));
            let context = context(&CancellationToken::new());
            let result = collect(&join(left, right, kind, condition), &context).await;
            match matched {
                Some(matched) => assert_eq!(result.unwrap().len(), usize::from(matched == kept_if), "{kind:?} {candidates:?}"),
                None => assert_eq!(result.unwrap_err().code.name, "rtdb.lang/division-by-zero", "{kind:?} {candidates:?}"),
            }
            support::assert_spill_released(|| context.spill_bytes()).await; assert_eq!(context.memory.used_bytes(), 0);
        }
    }
}

#[tokio::test]
async fn a_left_join_keeps_each_row_with_a_null_key_once() {
    fn nulls(id: u32,count: usize) -> Arc<Relation> {
        Arc::new(Relation::new(Schema::new(vec![Field { id: ColumnId(id),name: format!("k{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type: LogicalType::Null }]).unwrap(),RelationNode::Values { rows: vec![vec![Expr::Literal(Value::Null)];count] }).unwrap())
    }
    for (left_rows,right_rows,expected) in [(1,2,1),(2,2,2),(2,1,2)] {
        let left = nulls(0,left_rows);let right = nulls(1,right_rows);
        let condition = Expr::binary(BinaryOp::Eq,left.schema().fields()[0].expression(),right.schema().fields()[0].expression());
        let context = context(&CancellationToken::new());
        assert_eq!(collect(&join(left,right,JoinKind::Left,condition),&context).await.unwrap(),vec![vec![Value::Null,Value::Null];expected]);
        assert_eq!(context.memory.used_bytes(),0);support::assert_spill_released(|| context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn extracted_equality_keys_reject_mismatched_pairs_before_theta_expressions() {
    for (right_value, zero_at, matches) in [(2, 3, false), (1, 2, true)] {
        let left = numbers(0, "l", &[1]); let right = numbers(1, "r", &[right_value]);
        let lhs = left.schema().fields()[0].expression(); let rhs = right.schema().fields()[0].expression();
        let denominator = Expr::binary(BinaryOp::Subtract, Expr::binary(BinaryOp::Add, lhs.clone(), rhs.clone()), Expr::Literal(Value::I64(zero_at)));
        let theta = Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), denominator), Expr::Literal(Value::I64(0)));
        let key = Expr::binary(BinaryOp::Eq, Expr::binary(BinaryOp::Add, lhs, Expr::Literal(Value::I64(1))), Expr::binary(BinaryOp::Add, rhs, Expr::Literal(Value::I64(1))));
        let context = context(&CancellationToken::new());
        let actual = collect(&join(left, right, JoinKind::Inner, Expr::binary(BinaryOp::And, theta, key)), &context).await;
        if matches { assert!(actual.is_err()); } else { assert!(actual.unwrap().is_empty()); }
        support::assert_spill_released(|| context.spill_bytes()).await; assert_eq!(context.memory.used_bytes(), 0);
    }
}

fn keyed(id: u32, key: Option<bool>) -> Arc<Relation> {
    let fields = vec![
        Field { id: ColumnId(id), name: format!("key{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::Bool).maybe() },
        Field { id: ColumnId(id + 1), name: format!("value{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) },
    ];
    Arc::new(Relation::new(Schema::new(fields).unwrap(), RelationNode::Values { rows: vec![vec![Expr::Literal(key.map_or(Value::Null, Value::Bool)), Expr::Literal(Value::I64(0))]] }).unwrap())
}

#[tokio::test]
async fn a_pair_with_an_unknown_key_never_matches() {
    for (kind, expected_rows) in [(JoinKind::Inner, 0), (JoinKind::Semi, 0), (JoinKind::Left, 1), (JoinKind::Right, 1), (JoinKind::Full, 2), (JoinKind::Anti, 0)] {
        for right_key in [Some(true), None] {
            let left = keyed(0, None); let right = keyed(2, right_key);
            let key = Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
            let zero = Expr::binary(BinaryOp::Add, left.schema().fields()[1].expression(), right.schema().fields()[1].expression());
            let theta = Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), zero), Expr::Literal(Value::I64(0)));
            let context = context(&CancellationToken::new());
            let result = collect(&join(left, right, kind, Expr::binary(BinaryOp::And, key, theta)), &context).await;
            if kind == JoinKind::Anti { assert!(result.is_err(), "{right_key:?}"); }
            // A pair with an unknown key never matches. The rest of its condition may still fail, or go untested.
            else if right_key.is_none() && let Err(error) = &result { assert_eq!(error.code.name, "rtdb.lang/division-by-zero", "{kind:?}"); }
            else { assert_eq!(result.unwrap().len(), expected_rows, "{kind:?} {right_key:?}"); }
            support::assert_spill_released(|| context.spill_bytes()).await; assert_eq!(context.memory.used_bytes(), 0);
        }
    }
}

fn typed_rows(first: u32, types: &[ScalarType], rows: Vec<Vec<Value>>) -> Arc<Relation> {
    let fields = types.iter().enumerate().map(|(offset, ty)| {
        let id = first + offset as u32;
        Field { id: ColumnId(id), name: format!("k{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ty.clone()).maybe() }
    }).collect();
    let rows = rows.into_iter().map(|row| row.into_iter().map(Expr::Literal).collect()).collect();
    Arc::new(Relation::new(Schema::new(fields).unwrap(), RelationNode::Values { rows }).unwrap())
}

#[tokio::test]
async fn anti_equijoin_preserves_nulls_and_rechecks_colliding_keys_in_probe_order() {
    use Value::{I64, Null};

    let large = 1_i64 << 53;
    let probe = typed_rows(0, &[ScalarType::I64], vec![vec![I64(7)], vec![I64(large + 1)], vec![Null],
        vec![I64(31)], vec![I64(large)], vec![I64(large + 1)], vec![I64(11)]]);
    let build = typed_rows(1, &[ScalarType::I64], vec![vec![I64(7)], vec![I64(7)], vec![I64(large)], vec![Null], vec![I64(11)]]);
    let key = Expr::binary(BinaryOp::Eq, probe.schema().fields()[0].expression(), build.schema().fields()[0].expression());
    let context = context(&CancellationToken::new());
    let rows = collect(&join(probe, build, JoinKind::Anti, key), &context).await.unwrap();
    assert_eq!(rows, [vec![I64(large + 1)], vec![Null], vec![I64(31)], vec![I64(large + 1)]]);
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn anti_equijoin_matches_composite_keys_across_widths_and_byte_layouts_in_memory_and_on_disk() {
    use Value::{Binary, Bool, I16, I32, Null, Utf8};

    let probe = typed_rows(0, &[ScalarType::Bool, ScalarType::I16, ScalarType::Utf8, ScalarType::I32], vec![
        vec![Bool(true), I16(-12), Utf8("café".into()), I32(1)],
        vec![Bool(false), I16(-12), Utf8("café".into()), I32(2)],
        vec![Bool(true), I16(25), Utf8("other".into()), I32(3)],
        vec![Bool(false), I16(-12), Utf8("café".into()), I32(4)],
    ]);
    let build = typed_rows(4, &[ScalarType::Bool, ScalarType::I32, ScalarType::Binary], vec![
        vec![Bool(true), I32(-12), Binary("café".as_bytes().to_vec())],
        vec![Bool(true), I32(25), Binary(b"other".to_vec())],
        vec![Null, I32(-12), Binary("café".as_bytes().to_vec())],
    ]);
    let comparisons = [2, 0, 1].map(|index| {
        let mut operands = [probe.schema().fields()[index].expression(), build.schema().fields()[index].expression()];
        if index == 0 { operands.swap(0, 1); }
        let [left, right] = operands;
        Expr::binary(BinaryOp::Eq, left, right)
    });
    let condition = comparisons.into_iter().reduce(|left, right| Expr::binary(BinaryOp::And, left, right)).unwrap();
    let query = join(probe, build, JoinKind::Anti, condition);
    for threshold in [i64::MAX, 1] {
        let context = join_context(&CancellationToken::new(), threshold);
        assert_eq!(collect(&query, &context).await.unwrap(), [
            vec![Bool(false), I16(-12), Utf8("café".into()), I32(2)],
            vec![Bool(false), I16(-12), Utf8("café".into()), I32(4)],
        ]);
        assert_eq!(context.spill_peak_bytes() > 0, threshold == 1);
        support::assert_spill_released(|| context.spill_bytes()).await;
        assert_eq!(context.memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn anti_equijoin_preserves_signed_zero_nan_and_mixed_float_equality() {
    use Value::{F32, F64, I64, Null};

    let large = 1_i64 << 53;
    for (probe_type, probe_keys, build_keys, expected) in [
        (ScalarType::F32, vec![F32(-0.0), F32(0.0), F32(1.5), F32(f32::from_bits(0x7fc0_0000)), Null],
            vec![F64(0.0), F64(1.5), F64(f64::from_bits(0x7ff8_0000_0000_0000)), Null], [vec![4], vec![4]]),
        (ScalarType::I64, vec![I64(0), I64(large), I64(large + 1), I64(large + 2), Null],
            vec![F64(-0.0), F64(large as f64), Null], [vec![2, 3, 4], vec![3, 4, 2]]),
    ] {
        let probe_rows = probe_keys.into_iter().enumerate().map(|(id, key)| vec![key, I64(id as i64)]).collect();
        let probe = typed_rows(0, &[probe_type, ScalarType::I64], probe_rows);
        let build = typed_rows(2, &[ScalarType::F64], build_keys.into_iter().map(|key| vec![key]).collect());
        let key = Expr::binary(BinaryOp::Eq, probe.schema().fields()[0].expression(), build.schema().fields()[0].expression());
        let query = join(probe, build, JoinKind::Anti, key);
        for (threshold, expected_ids) in [i64::MAX, 1].into_iter().zip(expected) {
            let context = join_context(&CancellationToken::new(), threshold);
            let rows = collect(&query, &context).await.unwrap();
            assert_eq!(rows.into_iter().map(|row| row[1].clone()).collect::<Vec<_>>(), expected_ids.into_iter().map(I64).collect::<Vec<_>>());
            assert_eq!(context.spill_peak_bytes() > 0, threshold == 1);
            support::assert_spill_released(|| context.spill_bytes()).await;
            assert_eq!(context.memory.used_bytes(), 0);
        }
    }
}

#[tokio::test]
async fn mixed_numeric_join_spill_keeps_signed_zero_fanout_in_candidate_order() {
    use Value::{F32, F64, I16, I64, Null};

    let build = typed_rows(0, &[ScalarType::F64, ScalarType::I64, ScalarType::I64], vec![
        vec![F64(-0.0), I64(-12), I64(10)],
        vec![F64(f64::from_bits(0x7ff8_0000_0000_0123)), I64(-12), I64(11)],
        vec![Null, I64(-12), I64(12)],
        vec![F64(0.0), I64(-12), I64(13)],
    ]);
    let RelationNode::Values { rows } = build.node() else { unreachable!() };
    let pages = rows.chunks(2).map(<[_]>::to_vec).collect();
    let build = Arc::new(Relation::new(build.schema().clone(), RelationNode::LiteralPages { pages }).unwrap());
    let probe = typed_rows(3, &[ScalarType::F32, ScalarType::I16, ScalarType::I64], vec![
        vec![F32(0.0), I16(-12), I64(20)],
        vec![F32(f32::NAN), I16(-12), I64(21)],
        vec![Null, I16(-12), I64(22)],
        vec![F32(-0.0), I16(-12), I64(23)],
        vec![F32(0.0), I16(-13), I64(24)],
    ]);
    let second_column = Expr::binary(BinaryOp::Eq, probe.schema().fields()[1].expression(), build.schema().fields()[1].expression());
    let first_column = Expr::binary(BinaryOp::Eq, build.schema().fields()[0].expression(), probe.schema().fields()[0].expression());
    let query = join(build, probe, JoinKind::Inner, Expr::binary(BinaryOp::And, second_column, first_column));

    for threshold in [i64::MAX, 1] {
        let context = join_context(&CancellationToken::new(), threshold);
        let rows = collect(&query, &context).await.unwrap();
        let mut ids = rows.into_iter().map(|row| {
            let (I64(build), I64(probe)) = (&row[2], &row[5]) else { panic!("Expected ids") };
            (*probe, *build)
        }).collect::<Vec<_>>();
        // The parts of a spilled join come one after the other, so only a join in memory keeps the order of its probe.
        if threshold == 1 { ids.sort_unstable(); }
        assert_eq!(ids, [(20, 10), (20, 13), (21, 11), (23, 10), (23, 13)]);
        assert_eq!(context.spill_peak_bytes() > 0, threshold == 1);
        support::assert_spill_released(|| context.spill_bytes()).await;
        assert_eq!(context.memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn mixed_unit_anti_duration_keys_do_not_overflow_before_a_matching_key() {
    let duration = |value, unit| Value::Duration { value, unit };
    for build_values in [[i64::MAX, 1], [1, i64::MAX]] {
        let probe = typed_rows(0, &[ScalarType::Duration(TimeUnit::Nanosecond)], vec![vec![duration(1_000_000_000, TimeUnit::Nanosecond)]]);
        let build = typed_rows(1, &[ScalarType::Duration(TimeUnit::Second)], build_values.into_iter().map(|value| vec![duration(value, TimeUnit::Second)]).collect());
        let key = Expr::binary(BinaryOp::Eq, probe.schema().fields()[0].expression(), build.schema().fields()[0].expression());
        assert!(collect(&join(probe, build, JoinKind::Anti, key), &context(&CancellationToken::new())).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn fallible_anti_residuals_observe_native_build_order_within_reached_partitions() {
    use rtdb_value::error::AnomalyCategory;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq)]
    #[serde(untagged)]
    enum Outcome {
        Rows { rows: Vec<i64> },
        Error { error: String },
    }

    #[derive(Deserialize)]
    struct Case {
        id: String,
        probe: (Option<i64>, i64, i64),
        build: Vec<(Option<i64>, i64)>,
        #[serde(default)]
        first_build_key_collides: bool,
        native: Outcome,
        native_spill: Option<Outcome>,
    }

    let fixture = r#"[
  {
    "id": "null_probe_key",
    "probe": [null, 0, 101],
    "build": [[null, 0], [null, 1]],
    "native": {"error": "rtdb.lang/division-by-zero"}
  },
  {
    "id": "unequal_hashes_in_the_same_partition",
    "probe": [15, 0, 102],
    "build": [[null, 0], [15, 1]],
    "native": {"error": "rtdb.lang/division-by-zero"}
  },
  {
    "id": "unequal_hashes_in_different_partitions",
    "probe": [1, 0, 103],
    "build": [[null, 0], [1, 1]],
    "native": {"error": "rtdb.lang/division-by-zero"},
    "native_spill": {"rows": []}
  },
  {
    "id": "true_match_before_the_unknown_key",
    "probe": [15, 0, 104],
    "build": [[15, 1], [null, 0]],
    "native": {"rows": []}
  },
  {
    "id": "unequal_nonnull_keys",
    "probe": [1, 0, 105],
    "build": [[15, 0], [15, 1]],
    "native": {"rows": [105]}
  },
  {
    "id": "colliding_hashes_with_no_equal_key",
    "probe": [9007199254740992, 0, 106],
    "build": [[9007199254740993, 0], [9007199254740993, 1]],
    "first_build_key_collides": true,
    "native": {"rows": [106]}
  },
  {
    "id": "colliding_hashes_before_a_reached_error",
    "probe": [9007199254740992, 0, 107],
    "build": [[9007199254740993, 0], [9007199254740992, 0], [9007199254740992, 1]],
    "first_build_key_collides": true,
    "native": {"error": "rtdb.lang/division-by-zero"}
  },
  {
    "id": "true_match_before_a_same_hash_error",
    "probe": [9007199254740992, 0, 108],
    "build": [[9007199254740992, 1], [9007199254740992, 0]],
    "native": {"rows": []}
  }
]"#;
    let cases: Vec<Case> = serde_json::from_str(fixture).unwrap();
    for case in cases {
        let (probe_key, probe_input, probe_id) = case.probe;
        let key_value = |key: Option<i64>| key.map_or(Value::Null, Value::I64);
        if case.first_build_key_collides {
            let build_key = case.build[0].0;
            assert_ne!(probe_key, build_key, "{}", case.id);
            assert_eq!(
                rtdb_columnar::hash_value(&key_value(probe_key), 0).unwrap(),
                rtdb_columnar::hash_value(&key_value(build_key), 0).unwrap(),
                "{}",
                case.id,
            );
        }

        let probe = typed_rows(
            0,
            &[ScalarType::I64, ScalarType::I64, ScalarType::I64],
            vec![vec![
                key_value(probe_key),
                Value::I64(probe_input),
                Value::I64(probe_id),
            ]],
        );
        let build = typed_rows(
            3,
            &[ScalarType::I64, ScalarType::I64],
            case.build
                .into_iter()
                .map(|(key, input)| vec![key_value(key), Value::I64(input)])
                .collect(),
        );
        let key = Expr::binary(
            BinaryOp::Eq,
            probe.schema().fields()[0].expression(),
            build.schema().fields()[0].expression(),
        );
        let denominator = Expr::binary(
            BinaryOp::Add,
            probe.schema().fields()[1].expression(),
            build.schema().fields()[1].expression(),
        );
        let quotient = Expr::binary(
            BinaryOp::Divide,
            Expr::Literal(Value::F64(1.0)),
            denominator,
        );
        let residual = Expr::binary(BinaryOp::Gt, quotient, Expr::Literal(Value::F64(0.0)));
        let query = join(
            probe,
            build,
            JoinKind::Anti,
            Expr::binary(BinaryOp::And, key, residual),
        );
        assert!(
            matches!(
                query.relation().node(),
                RelationNode::Join {
                    kind: JoinKind::Anti,
                    ..
                }
            ),
            "{}",
            case.id
        );

        for (spill, threshold) in [(false, i64::MAX), (true, 1)] {
            let label = format!("{} (spill={spill})", case.id);
            let context = join_context(&CancellationToken::new(), threshold);
            let outcome = match collect(&query, &context).await {
                Ok(rows) => Outcome::Rows {
                    rows: rows
                        .into_iter()
                        .map(|row| match row[2] {
                            Value::I64(id) => id,
                            ref other => panic!("{label}: unexpected probe id {other:?}"),
                        })
                        .collect(),
                },
                Err(error) => {
                    assert_eq!(
                        error.category(),
                        AnomalyCategory::Incorrect,
                        "{label}: {error:?}"
                    );
                    Outcome::Error { error: error.code.name.to_owned() }
                }
            };
            let expected = if spill {
                case.native_spill.as_ref().unwrap_or(&case.native)
            } else {
                &case.native
            };
            assert_eq!(&outcome, expected, "{label}");
            assert_eq!(context.spill_peak_bytes() > 0, spill, "{label}");
            support::assert_spill_released(|| context.spill_bytes()).await;
            assert_eq!(context.memory.used_bytes(), 0, "{label}");
        }
    }
}

#[tokio::test]
async fn composite_hashes_follow_equality_pair_order_in_both_input_schemas() {
    let left = keyed(0, Some(true)); let right = keyed(2, Some(true));
    let first = Expr::binary(BinaryOp::Eq, right.schema().fields()[1].expression(), left.schema().fields()[1].expression());
    let second = Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
    let context = context(&CancellationToken::new());
    assert_eq!(collect(&join(left, right, JoinKind::Inner, Expr::binary(BinaryOp::And, first, second)), &context).await.unwrap(), [vec![Value::Bool(true), Value::I64(0), Value::Bool(true), Value::I64(0)]]);
    support::assert_spill_released(|| context.spill_bytes()).await; assert_eq!(context.memory.used_bytes(), 0);
}

#[test]
fn cancelling_a_suspended_build_key_releases_the_input_and_spool() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let left_base = numbers(0, "l", &[1]); let right = numbers(1, "r", &[]);
        let sleep_args = vec![Expr::Literal(Value::Duration { value: 60_000, unit: TimeUnit::Millisecond })];
        let rtdb_lang::Selected::Effect { dispatch, .. } = rtdb_lang::FunctionCatalog::shared_builtins()
            .select_scalar(rtdb_plan::ScalarId::Sleep, &[sleep_args[0].data_type()])
            .unwrap()
        else { panic!("sleep is an effect") };
        let slept = Field { id: ColumnId(10), name: "slept".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Null };
        let left = Arc::new(left_base.effect(dispatch, sleep_args, slept.clone()).unwrap());
        let key = Expr::call(rtdb_plan::ScalarId::Format, vec![Expr::Literal(Value::Utf8("%s%s".into())), slept.expression(), left.schema().fields()[0].expression()]).unwrap();
        let right_key = Expr::call(rtdb_plan::ScalarId::Str, vec![right.schema().fields()[0].expression()]).unwrap();
        let condition = Expr::binary(BinaryOp::Eq, key, right_key);
        let cancel = CancellationToken::new();
        let context = hosted_join_context(rtdb_query::QueryHost::of_effects(&effects), &cancel, i64::MAX);
        let query = join(left, right, JoinKind::Inner, condition);
        let mut cursor = query.execute(Arc::clone(&context), vec![]).await.unwrap();
        let (result, ()) = tokio::join!(cursor.next_batch(), async { tokio::task::yield_now().await; cancel.cancel(); });
        assert_eq!(result.err().unwrap().code.name, "rtdb.query-operators/query-cancelled");
        drop(cursor); support::assert_spill_released(|| context.spill_bytes()).await; assert_eq!(context.memory.used_bytes(), 0);
    });
}

#[tokio::test]
async fn outer_theta_keeps_projected_nonnullable_types_before_synthetic_null_row() {
    let left = numbers(0,"l",&[1]);let right = numbers(1,"r",&[2]);
    let division = Expr::binary(BinaryOp::Divide,Expr::Literal(Value::I64(1)),right.schema().fields()[0].expression());
    let first = Expr::binary(BinaryOp::Eq,division,Expr::Literal(Value::I64(0)));
    let second = Expr::binary(BinaryOp::Eq,left.schema().fields()[0].expression(),right.schema().fields()[0].expression());
    let condition = Expr::Unary { op: rtdb_plan::UnaryOp::IsNull,expr: Box::new(Expr::binary(BinaryOp::Or,first,second)) };
    let context = context(&CancellationToken::new());
    assert_eq!(collect(&join(left,right,JoinKind::Left,condition),&context).await.unwrap(),[vec![Value::I64(1),Value::Null]]);
    assert_eq!(context.memory.used_bytes(),0);support::assert_spill_released(|| context.spill_bytes()).await;
}

fn measured(id: u32, rows: &[(i64, Option<f64>)]) -> Arc<Relation> {
    let fields = vec![
        Field { id: ColumnId(id), name: format!("k{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) },
        Field { id: ColumnId(id + 1), name: format!("v{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::F64).maybe() },
    ];
    let rows = rows.iter().map(|&(key, value)| vec![Expr::Literal(Value::I64(key)), Expr::Literal(value.map_or(Value::Null, Value::F64))]).collect();
    Arc::new(Relation::new(Schema::new(fields).unwrap(), RelationNode::Values { rows }).unwrap())
}

#[tokio::test]
async fn an_inner_join_residual_keeps_pairs_it_holds_for_and_meets_later_conjuncts_only_after_earlier_ones() {
    let left = measured(0, &[(1, Some(1.0)), (2, Some(2.0)), (3, None), (4, Some(4.0)), (4, Some(5.0))]);
    let right = measured(2, &[(1, Some(1.0)), (2, Some(3.0)), (3, Some(5.0)), (4, Some(4.5))]);
    let (lk, lv) = (left.schema().fields()[0].expression(), left.schema().fields()[1].expression());
    let (rk, rv) = (right.schema().fields()[0].expression(), right.schema().fields()[1].expression());
    let key = Expr::binary(BinaryOp::Eq, lk, rk);
    let differs = Expr::binary(BinaryOp::NotEq, lv.clone(), rv.clone());
    let context = context(&CancellationToken::new());
    let rows = collect(&join(left.clone(), right.clone(), JoinKind::Inner, Expr::binary(BinaryOp::And, key.clone(), differs.clone())), &context).await.unwrap();
    let keys: Vec<_> = rows.iter().map(|row| (row[0].clone(), row[1].clone())).collect();
    assert_eq!(keys, [(Value::I64(2), Value::F64(2.0)), (Value::I64(4), Value::F64(4.0)), (Value::I64(4), Value::F64(5.0))]);

    let inverse = Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, Expr::Literal(Value::F64(1.0)), Expr::binary(BinaryOp::Subtract, lv, rv)), Expr::Literal(Value::F64(0.0)));
    let guarded = Expr::binary(BinaryOp::And, key, Expr::binary(BinaryOp::And, differs, inverse));
    let rows = collect(&join(left, right, JoinKind::Inner, guarded), &context).await.unwrap();
    assert_eq!(rows.iter().map(|row| row[1].clone()).collect::<Vec<_>>(), [Value::F64(5.0)], "the equal pair never meets the division");
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn residual_conjuncts_keep_sparse_fanout_in_pair_order_and_exclude_unknown_matches() {
    let left = measured(0, &[(1, Some(1.0)), (1, None), (1, Some(3.0)), (1, Some(4.0)), (1, Some(2.0))]);
    let right = measured(2, &[(1, Some(1.0)), (2, Some(9.0)), (1, Some(2.0))]);
    let (lk, lv) = (left.schema().fields()[0].expression(), left.schema().fields()[1].expression());
    let (rk, rv) = (right.schema().fields()[0].expression(), right.schema().fields()[1].expression());
    let key = Expr::binary(BinaryOp::Eq, lk, rk);
    let differs = Expr::binary(BinaryOp::NotEq, lv.clone(), rv.clone());
    let missing = Expr::Unary { op: rtdb_plan::UnaryOp::IsNull, expr: Box::new(lv.clone()) };
    let delta = Expr::binary(BinaryOp::Subtract, lv, rv);
    let reciprocal = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::F64(1.0)), delta.clone());
    let positive = Expr::binary(BinaryOp::Gt, reciprocal, Expr::Literal(Value::F64(0.0)));
    let bounded = Expr::binary(BinaryOp::Lt, delta, Expr::Literal(Value::F64(3.0)));
    let passes = Expr::binary(BinaryOp::Or, missing, Expr::binary(BinaryOp::And, positive, bounded));
    let condition = Expr::binary(BinaryOp::And, key, Expr::binary(BinaryOp::And, differs, passes));
    let context = context(&CancellationToken::new());
    let rows = collect(&join(left, right, JoinKind::Inner, condition), &context).await.unwrap();
    assert_eq!(rows.into_iter().map(|row| (row[1].clone(), row[3].clone())).collect::<Vec<_>>(), [
        (Value::F64(3.0), Value::F64(1.0)),
        (Value::F64(2.0), Value::F64(1.0)),
        (Value::F64(3.0), Value::F64(2.0)),
        (Value::F64(4.0), Value::F64(2.0)),
    ]);
    support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn inner_join_residual_reports_the_first_candidate_error_across_conjuncts() {
    let left = typed_rows(0, &[ScalarType::I64, ScalarType::I64], vec![
        vec![Value::I64(1), Value::I64(0)],
        vec![Value::I64(1), Value::I64(1)],
    ]);
    let right = typed_rows(2, &[ScalarType::I64, ScalarType::I64], vec![vec![Value::I64(1), Value::I64(0)]]);
    let eq = Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
    let payload = Expr::binary(BinaryOp::Add, left.schema().fields()[1].expression(), right.schema().fields()[1].expression());
    let positive = |expr| Expr::binary(BinaryOp::Gt, expr, Expr::Literal(Value::I64(0)));
    let first = positive(Expr::binary(BinaryOp::Add, Expr::Literal(Value::I64(i64::MAX)), payload.clone()));
    let second = positive(Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), payload));
    let condition = Expr::binary(BinaryOp::And, eq, Expr::binary(BinaryOp::And, first, second));
    let context = context(&CancellationToken::new());
    let result = collect(&join(left, right, JoinKind::Inner, condition), &context).await;
    assert_eq!(result.unwrap_err().code.name, "rtdb.lang/division-by-zero");
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn duration_keys_with_a_fallible_join_residual_preserve_outer_and_single_cardinality() {
    let duration = |value| Value::Duration { value, unit: TimeUnit::Second };
    let left = typed_rows(0, &[ScalarType::Duration(TimeUnit::Second)], vec![vec![duration(1)], vec![duration(2)], vec![duration(3)]]);
    for (kind, inputs) in [(JoinKind::Left, [-1, 1, 2]), (JoinKind::Single, [1, 2, 0])] {
        let right = typed_rows(1, &[ScalarType::Duration(TimeUnit::Second), ScalarType::I64], inputs.into_iter()
            .map(|value| vec![duration(1), Value::I64(value)]).collect());
        let eq = Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        let divided = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(4)), right.schema().fields()[1].expression());
        let residual = Expr::binary(BinaryOp::Gt, divided, Expr::Literal(Value::I64(0)));
        let condition = Expr::binary(BinaryOp::And, eq, residual);
        let context = context(&CancellationToken::new());
        let result = collect(&join(left.clone(), right, kind, condition), &context).await;
        if kind == JoinKind::Single {
            assert_eq!(result.unwrap_err().code.name, "rtdb.query-operators/cardinality-violation");
        } else {
            assert_eq!(result.unwrap(), [
                vec![duration(1), duration(1), Value::I64(1)],
                vec![duration(1), duration(1), Value::I64(2)],
                vec![duration(2), Value::Null, Value::Null],
                vec![duration(3), Value::Null, Value::Null],
            ]);
        }
        assert_eq!(context.memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn an_inner_join_residual_is_evaluated_whole_for_every_key_matched_pair() {
    for (left_rows, matched) in [(vec![(1, Some(1.0)), (3, None)], true), (vec![(1, Some(1.0))], true)] {
        let left = measured(0, &left_rows);
        let right = measured(2, &[(1, Some(1.0)), (3, Some(5.0))]);
        let (lk, lv) = (left.schema().fields()[0].expression(), left.schema().fields()[1].expression());
        let (rk, rv) = (right.schema().fields()[0].expression(), right.schema().fields()[1].expression());
        let zero = Expr::binary(BinaryOp::Subtract, rk.clone(), rk.clone());
        let divides = Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), zero), Expr::Literal(Value::I64(0)));
        let condition = Expr::binary(BinaryOp::And, Expr::binary(BinaryOp::Eq, lk, rk), Expr::binary(BinaryOp::And, Expr::binary(BinaryOp::NotEq, lv, rv), divides));
        let context = context(&CancellationToken::new());
        let result = collect(&join(left, right, JoinKind::Inner, condition), &context).await;
        if matched { assert_eq!(result.unwrap_err().code.name, "rtdb.lang/division-by-zero"); } else { assert!(result.unwrap().is_empty()); }
        assert_eq!(context.memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn a_float_join_residual_orders_values_as_a_filter_does() {
    let left = measured(0, &[(1, Some(-0.0)), (2, Some(f64::NAN)), (3, None), (4, Some(f64::NEG_INFINITY))]);
    let right = measured(2, &[(1, Some(0.0)), (2, Some(f64::NAN)), (3, Some(1.0)), (4, Some(f64::INFINITY))]);
    let expr = |op| Expr::binary(BinaryOp::And,
        Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression()),
        Expr::binary(op, left.schema().fields()[1].expression(), right.schema().fields()[1].expression()),
    );
    let context = context(&CancellationToken::new());
    for (op, expected) in [(BinaryOp::NotEq, vec![4]), (BinaryOp::Lt, vec![4]), (BinaryOp::GtEq, vec![1, 2])] {
        let query = join(left.clone(), right.clone(), JoinKind::Inner, expr(op));
        let rows = collect(&query, &context).await.unwrap();
        let keys: Vec<_> = rows.into_iter().map(|row| row[0].clone()).collect();
        assert_eq!(keys, expected.into_iter().map(Value::I64).collect::<Vec<_>>(), "{op:?}");
    }
}

fn residual_input(id: u32, ty: ScalarType, payloads: Vec<Value>) -> Arc<Relation> {
    let fields = [
        ("key", LogicalType::Scalar(ScalarType::I64)),
        ("payload", LogicalType::Scalar(ty).maybe()),
        ("position", LogicalType::Scalar(ScalarType::I64)),
    ].into_iter().enumerate().map(|(offset, (name, data_type))| Field {
        id: ColumnId(id + offset as u32),
        name: format!("{name}{id}"),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type,
    }).collect();
    let rows = payloads.into_iter().enumerate().map(|(position, payload)| {
        vec![Expr::Literal(Value::I64(1)), Expr::Literal(payload), Expr::Literal(Value::I64(position as i64))]
    }).collect();
    Arc::new(Relation::new(Schema::new(fields).unwrap(), RelationNode::Values { rows }).unwrap())
}

#[tokio::test]
async fn typed_join_residuals_keep_true_pairs_in_candidate_order() {
    let text = |value: &str| Value::Utf8(value.into());
    let timestamp = |value| Value::instant(value, TimeUnit::Second, "UTC");
    let time = |value| Value::Time { value, unit: TimeUnit::Millisecond, bit_width: 32 };
    let duration = |value| Value::Duration { value, unit: TimeUnit::Nanosecond };
    for (low, high, equal_to_high) in [
        (text("z"), text("é"), text("é")),
        (Value::Bool(false), Value::Bool(true), Value::Bool(true)),
        (Value::DateDay(-1), Value::DateDay(0), Value::DateDay(0)),
        (Value::DateMilli(-1), Value::DateMilli(0), Value::DateMilli(1)),
        (timestamp(i64::MIN), timestamp(i64::MAX), timestamp(i64::MAX)),
        (time(0), time(100), time(100)),
        (duration(-1), duration(0), duration(0)),
        (Value::IntervalYearMonth(2), Value::IntervalYearMonth(3), Value::IntervalYearMonth(3)),
    ] {
        let LogicalType::Scalar(ty) = low.logical_type() else { unreachable!() };
        let left = residual_input(0, ty.clone(), vec![high.clone(), low.clone(), high, Value::Null]);
        let right = residual_input(3, ty.clone(), vec![low.clone(), Value::Null, low]);
        let key = Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        let left_value = left.schema().fields()[1].expression();
        let right_value = right.schema().fields()[1].expression();
        let greater = Expr::binary(BinaryOp::Gt, left_value.clone(), right_value);
        let matches_literal = Expr::binary(BinaryOp::Eq, left_value, Expr::Literal(equal_to_high));
        let condition = Expr::binary(BinaryOp::And, key, Expr::binary(BinaryOp::And, greater, matches_literal));
        let query = join(left, right, JoinKind::Inner, condition);
        for threshold in [i64::MAX, 1] {
            let context = join_context(&CancellationToken::new(), threshold);
            let rows = collect(&query, &context).await.unwrap();
            let positions: Vec<_> = rows.into_iter().map(|row| (row[2].clone(), row[5].clone())).collect();
            let expected = [(0, 0), (2, 0), (0, 2), (2, 2)].map(|(left, right)| (Value::I64(left), Value::I64(right)));
            assert_eq!(positions, expected, "{ty:?}, spill threshold {threshold}");
            assert_eq!(context.memory.used_bytes(), 0);
            support::assert_spill_released(|| context.spill_bytes()).await;
        }
    }
}

#[tokio::test]
async fn a_residual_compares_local_times_of_two_units() {
    let timestamp = |value, unit| Value::timestamp(value, unit, None).unwrap();
    let ty = |unit| ScalarType::Timestamp { unit, timezone: None };
    let left = residual_input(0, ty(TimeUnit::Second), vec![timestamp(1, TimeUnit::Second)]);
    let right = residual_input(3, ty(TimeUnit::Microsecond), vec![timestamp(1_000_000, TimeUnit::Microsecond)]);
    let condition = |left: &Relation, right: &Relation, residual| {
        let key = Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        Expr::binary(BinaryOp::And, key, residual)
    };
    let differs = Expr::binary(BinaryOp::NotEq, left.schema().fields()[1].expression(), right.schema().fields()[1].expression());
    let context = context(&CancellationToken::new());
    let predicate = condition(&left, &right, differs);
    assert!(collect(&join(left, right.clone(), JoinKind::Inner, predicate), &context).await.unwrap().is_empty());
}

#[tokio::test]
async fn count_of_changed_float_values_in_a_temporal_self_join_matches_across_spill() {
    use rtdb_fold_persisted::PartitionState;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_plan::{AggregateExpr, AggregateFunction, Catalog, QualifiedTable, Scan, TemporalFilter};
    use rtdb_format::trie::TrieConfig;
    use rtdb_storage_encoding::position::{TransactionKey, TxId};
    use {rtdb_value::time::Interval, rtdb_storage_encoding::{ordered::StructFields, id::TableRef}};

    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 26);
    let table = TableRef::new("public", "accounts");
    for (version, rows) in [
        (1, vec![(1, Some(1.0)), (2, Some(-0.0)), (3, None), (4, Some(4.0))]),
        (2, vec![(1, Some(2.0)), (2, Some(0.0)), (3, Some(3.0)), (5, Some(5.0))]),
    ] {
        let mut tx = TransactionBuffer::new(state.snapshot(), TransactionKey {
            tx_id: TxId(version), system_time: Timestamp(version * 10),
        }, memory.clone()).unwrap();
        for (id, value) in rows {
            tx.put(table.clone(), StructFields::from([
                ("_id".into(), Value::I64(id)), ("balance".into(), value.map_or(Value::Null, Value::F64)),
            ]), Interval::ALL).unwrap();
        }
        state.apply(&tx.stage().unwrap()).unwrap();
    }
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
    let scan = |first, system_time| {
        let columns = ["_id", "balance"].into_iter().enumerate().map(|(offset, name)| Field {
            id: ColumnId(first + offset as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: binding.columns[name].clone(),
        }).collect();
        Arc::new(Relation::scan(Scan { table: binding.clone(), columns, valid_time: TemporalFilter::Default, system_time,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: vec![], nullness: Default::default(), includes_expired: false,
        }).unwrap())
    };
    let current = scan(0, TemporalFilter::Default);
    let past = scan(2, TemporalFilter::At(Box::new(Expr::Literal(Value::instant(10, TimeUnit::Microsecond, "UTC")))));
    let key = Expr::binary(BinaryOp::Eq, current.schema().fields()[0].expression(), past.schema().fields()[0].expression());
    let changed = Expr::binary(BinaryOp::NotEq, current.schema().fields()[1].expression(), past.schema().fields()[1].expression());
    let input = Arc::new(Relation::join(current, past, JoinKind::Inner, Some(Expr::binary(BinaryOp::And, key, changed))).unwrap());
    let field = Field { id: ColumnId(4), name: "count".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64) };
    let aggregate = AggregateExpr { field: field.clone(), function: AggregateFunction::CountStar, argument: None,
        distinct: false, filter: None, order_by: vec![] };
    let query = PreparedQuery::new(Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Aggregate {
        input, groups: vec![], aggregates: vec![aggregate],
    }).unwrap())).unwrap();
    for join_build_rows in [i64::MAX, 1] {
        let context = QueryContext::new(catalog.clone(), memory.clone(), Timestamp(30), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions {
            join_build_rows, ..Default::default()
        }, &CancellationToken::new()).unwrap();
        assert_eq!(collect(&query, &context).await.unwrap(), [vec![Value::I64(1)]]);
        assert_eq!(context.spill_peak_bytes() > 0, join_build_rows == 1);
        support::assert_spill_released(|| context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn hashed_probe_reads_the_selected_keys_of_another_join_in_output_order() {
    let build = measured(0, &[(2, Some(20.0)), (1, Some(10.0)), (2, Some(21.0))]);
    let probe = numbers(2, "probe_key", &[2, 1]);
    let condition = Expr::binary(BinaryOp::Eq, build.schema().fields()[0].expression(), probe.schema().fields()[0].expression());
    let selected = Arc::new(Relation::join(build, probe, JoinKind::Inner, Some(condition)).unwrap());
    let limited = Arc::new(Relation::new(selected.schema().clone(), RelationNode::Limit {
        input: selected, offset: None, fetch: Some(Expr::Literal(Value::I64(3))),
    }).unwrap());
    let build = numbers(3, "second_build_key", &[1, 2]);
    let condition = Expr::binary(BinaryOp::Eq, build.schema().fields()[0].expression(), limited.schema().fields()[2].expression());
    let query = join(build, limited, JoinKind::Inner, condition);

    let rows = collect(&query, &context(&CancellationToken::new())).await.unwrap();
    assert_eq!(rows, [
        vec![Value::I64(2), Value::I64(2), Value::F64(20.0), Value::I64(2)],
        vec![Value::I64(2), Value::I64(2), Value::F64(21.0), Value::I64(2)],
        vec![Value::I64(1), Value::I64(1), Value::F64(10.0), Value::I64(1)],
    ]);
}
