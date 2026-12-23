use std::collections::BTreeMap;
use std::sync::Arc;
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{AggregateExpr, AggregateFunction, BinaryOp, ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, Schema, SetOperator, SortExpr, WindowExpr, WindowFunction};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{logical::{LogicalType, ScalarType, TimeUnit}, error::Result, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

fn timestamp(value: i64, zoned: bool) -> Value { Value::Timestamp { value, unit: TimeUnit::Second, timezone: zoned.then(|| "UTC".into()) } }
fn field(id: u32, name: &str, data_type: LogicalType) -> Field { Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type } }
fn context() -> Arc<QueryContext> { zoned_context("+02:00") }
fn zoned_context(timezone: &str) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 24), Timestamp(0), timezone,
        rtdb_value::labels::ReaderScope::Unrestricted,
        QueryOptions { batch_rows: 1, sort_memory_bytes: 1, ..Default::default() }, &CancellationToken::new()).unwrap()
}
fn values(rows: Vec<Value>) -> Arc<Relation> {
    let data_type = LogicalType::join_all(&rows.iter().map(Value::logical_type).collect::<Vec<_>>());
    Arc::new(Relation::new(Schema::new(vec![field(0, "v", data_type)]).unwrap(), RelationNode::Values {
        rows: rows.into_iter().map(|value| vec![Expr::Literal(value)]).collect(),
    }).unwrap())
}
async fn collect(relation: Arc<Relation>, context: &Arc<QueryContext>) -> Result<Vec<Vec<Value>>> {
    let mut cursor = PreparedQuery::new(relation)?.execute(Arc::clone(context), vec![]).await?;
    let mut result = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() {
            result.push(batch.as_record_batch().schema().fields().iter().enumerate().map(|(index, field)| read_value(field, batch.as_record_batch().column(index).as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok(result)
}

#[tokio::test]
async fn spilled_sort_uses_session_order_and_extrema_reject_mixed_timestamp_vectors() {
    let context = context();
    let input = values(vec![timestamp(0, true), timestamp(0, false), timestamp(10_800, false)]);
    let column = input.schema().fields()[0].expression();
    let sort = Arc::new(Relation::new(input.schema().clone(), RelationNode::Sort { input: Arc::clone(&input), order_by: vec![SortExpr { expr: column.clone(), descending: false, nulls_first: false }] }).unwrap());
    assert_eq!(collect(sort, &context).await.unwrap(), vec![vec![timestamp(0, false)], vec![timestamp(0, true)], vec![timestamp(10_800, false)]]);
    let aggregates = [AggregateFunction::Min, AggregateFunction::Max].into_iter().enumerate().map(|(index, function)| AggregateExpr {
        field: field(1 + index as u32, "extreme", input.schema().fields()[0].data_type.clone().maybe()), function,
        argument: Some(column.clone()), distinct: false, filter: None, order_by: vec![],
    }).collect::<Vec<_>>();
    let schema = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect()).unwrap();
    let input_type = input.schema().fields()[0].data_type.clone();
    let aggregate = Arc::new(Relation::new(schema, RelationNode::Aggregate { input, groups: vec![], aggregates }).unwrap());
    let error = collect(aggregate, &context).await.unwrap_err();
    assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Incorrect);
    assert_eq!(error.code.name, "rtdb.query-operators/incomparable-min-max-types");
    let from_type = format!("#xt/type {}", input_type.to_edn().unwrap());
    assert_eq!(error.message.as_deref(), Some(format!("Incomparable types in min/max aggregate: {from_type}").as_str()));
    let json = serde_json::to_value(rtdb_value::diagnostics::JsonAnomaly::from(&error)).unwrap();
    assert_eq!(json["data"]["from-type"], from_type);
}

#[tokio::test]
async fn two_local_times_or_dates_compare_as_stored_where_the_session_zone_skipped_one() {
    // New York skipped 02:30 on 2026-03-08, which resolves to the instant of 03:30. Samoa skipped 2011-12-30.
    for (zone, earlier, later) in [
        ("America/New_York", timestamp(1_772_937_000, false), timestamp(1_772_940_600, false)),
        ("Pacific/Apia", Value::DateDay(15_338), Value::DateDay(15_339)),
    ] {
        let context = zoned_context(zone);
        let input = values(vec![later.clone(), earlier.clone(), earlier.clone()]);
        let schema = input.schema().clone();
        let data_type = schema.fields()[0].data_type.clone();
        let column = schema.fields()[0].expression();
        let (first, second) = (vec![earlier.clone()], vec![later.clone()]);

        for (op, expected) in [
            (BinaryOp::Eq, vec![second.clone()]), (BinaryOp::Lt, vec![first.clone(), first.clone()]), (BinaryOp::GtEq, vec![second.clone()]),
        ] {
            let predicate = Expr::binary(op, column.clone(), Expr::Literal(later.clone()));
            let filter = Arc::new(Relation::new(schema.clone(), RelationNode::Filter { input: Arc::clone(&input), predicate }).unwrap());
            assert_eq!(collect(filter, &context).await.unwrap(), expected, "{op:?} in {zone}");
        }

        for (descending, expected) in [(false, [&first, &first, &second]), (true, [&second, &first, &first])] {
            let order_by = vec![SortExpr { expr: column.clone(), descending, nulls_first: false }];
            let sort = Arc::new(Relation::new(schema.clone(), RelationNode::Sort { input: Arc::clone(&input), order_by }).unwrap());
            assert_eq!(collect(sort, &context).await.unwrap(), expected.map(Clone::clone), "in {zone}");
        }

        let aggregates = [AggregateFunction::Min, AggregateFunction::Max].into_iter().enumerate().map(|(index, function)| AggregateExpr {
            field: field(1 + index as u32, "extreme", data_type.clone().maybe()), function,
            argument: Some(column.clone()), distinct: false, filter: None, order_by: vec![],
        }).collect::<Vec<_>>();
        let extremes = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect()).unwrap();
        let aggregate = Arc::new(Relation::new(extremes, RelationNode::Aggregate { input: Arc::clone(&input), groups: vec![], aggregates }).unwrap());
        assert_eq!(collect(aggregate, &context).await.unwrap(), vec![vec![earlier.clone(), later.clone()]], "in {zone}");

        let group = NamedExpr { field: field(1, "group", data_type), expr: column };
        let count = AggregateExpr { field: field(2, "n", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::CountStar,
            argument: None, distinct: false, filter: None, order_by: vec![] };
        let counted = Schema::new(vec![group.field.clone(), count.field.clone()]).unwrap();
        let grouped = Arc::new(Relation::new(counted, RelationNode::Aggregate { input: Arc::clone(&input), groups: vec![group], aggregates: vec![count] }).unwrap());
        assert_eq!(collect(grouped, &context).await.unwrap(), vec![vec![later.clone(), Value::I64(1)], vec![earlier.clone(), Value::I64(2)]], "in {zone}");

        let distinct = Arc::new(Relation::new(schema.clone(), RelationNode::Distinct { input: Arc::clone(&input) }).unwrap());
        assert_eq!(collect(distinct, &context).await.unwrap(), vec![second.clone(), first.clone()], "in {zone}");
        for (operator, expected) in [(SetOperator::Intersect, vec![first.clone()]), (SetOperator::Except, vec![second.clone()])] {
            let set = Arc::new(Relation::new(schema.clone(), RelationNode::Set {
                left: Arc::clone(&input), right: values(vec![earlier.clone()]), operator, all: false,
            }).unwrap());
            assert_eq!(collect(set, &context).await.unwrap(), expected, "in {zone}");
        }
    }
}

#[tokio::test]
async fn a_local_time_meets_a_zoned_one_at_its_instant_unless_the_zone_skipped_it() {
    let context = zoned_context("America/New_York");
    let input = values(vec![timestamp(1_772_937_000, false), timestamp(1_772_940_600, false), timestamp(1_772_940_601, false)]);
    let predicate = Expr::binary(BinaryOp::Eq, input.schema().fields()[0].expression(), Expr::Literal(timestamp(1_772_955_000, true)));
    let filter = Arc::new(Relation::new(input.schema().clone(), RelationNode::Filter { input, predicate }).unwrap());
    assert_eq!(collect(filter, &context).await.unwrap(), vec![vec![timestamp(1_772_940_600, false)]]);
}

#[tokio::test]
async fn spilled_temporal_distinct_grouping_and_intersection_keep_their_key_rules() {
    let context = context();
    let input = values(vec![timestamp(0, false), timestamp(-7_200, true), timestamp(1, false)]);
    let distinct = Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input: Arc::clone(&input) }).unwrap());
    assert_eq!(collect(distinct, &context).await.unwrap(), vec![vec![timestamp(0, false)], vec![timestamp(-7_200, true)], vec![timestamp(1, false)]]);
    let group = NamedExpr { field: field(1, "group", input.schema().fields()[0].data_type.clone()), expr: input.schema().fields()[0].expression() };
    let count = AggregateExpr { field: field(2, "n", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::CountStar,
        argument: None, distinct: false, filter: None, order_by: vec![] };
    let schema = Schema::new(vec![group.field.clone(), count.field.clone()]).unwrap();
    let grouped = Arc::new(Relation::new(schema, RelationNode::Aggregate { input: Arc::clone(&input), groups: vec![group], aggregates: vec![count] }).unwrap());
    assert_eq!(collect(grouped, &context).await.unwrap(), vec![vec![timestamp(0, false), Value::I64(1)], vec![timestamp(-7_200, true), Value::I64(1)], vec![timestamp(1, false), Value::I64(1)]]);
    let right = values(vec![timestamp(-7_200, true)]);
    let intersection = Arc::new(Relation::new(input.schema().clone(), RelationNode::Set { left: input, right, operator: SetOperator::Intersect, all: true }).unwrap());
    assert_eq!(collect(intersection, &context).await.unwrap(), vec![vec![timestamp(-7_200, true)]]);
}

/// A local time, the one New York skipped beside it, and their instant in two units: the skipped time equals none of the others, and there are three groups.
#[tokio::test]
async fn a_mixed_local_and_zoned_column_groups_alike_in_every_row_order() {
    fn orders(rows: &[Value]) -> Vec<Vec<Value>> {
        if rows.is_empty() { return vec![vec![]]; }
        (0..rows.len()).flat_map(|first| {
            let mut rest = rows.to_vec();
            let row = rest.remove(first);
            orders(&rest).into_iter().map(move |mut order| { order.insert(0, row.clone()); order })
        }).collect()
    }
    let context = zoned_context("America/New_York");
    let instant = 1_772_955_000;
    let zoned = timestamp(instant, true);
    let micros = Value::Timestamp { value: instant * 1_000_000, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    let (skipped, shown) = (timestamp(1_772_937_000, false), timestamp(1_772_940_600, false));
    let is_zoned = |value: &Value| matches!(value, Value::Timestamp { timezone: Some(_), .. });
    let integer = LogicalType::Scalar(ScalarType::I64);
    for rows in orders(&[skipped.clone(), shown.clone(), zoned.clone(), micros]) {
        let input = values(rows.clone());
        let schema = input.schema().clone();
        let column = schema.fields()[0].expression();

        let predicate = Expr::binary(BinaryOp::Eq, column.clone(), Expr::Literal(zoned.clone()));
        let filter = Arc::new(Relation::new(schema.clone(), RelationNode::Filter { input: Arc::clone(&input), predicate }).unwrap());
        assert_eq!(collect(filter, &context).await.unwrap().len(), 3, "{rows:?}");

        let distinct = Arc::new(Relation::new(schema.clone(), RelationNode::Distinct { input: Arc::clone(&input) }).unwrap());
        let distinct = collect(distinct, &context).await.unwrap();
        assert_eq!(distinct.len(), 3, "{rows:?}");
        assert_eq!(distinct.iter().filter(|row| is_zoned(&row[0])).count(), 1, "{rows:?}");

        let count = |distinct: bool| AggregateExpr { field: field(2, "n", integer.clone()), function: if distinct { AggregateFunction::Count } else { AggregateFunction::CountStar },
            argument: distinct.then(|| column.clone()), distinct, filter: None, order_by: vec![] };
        let group = NamedExpr { field: field(1, "group", schema.fields()[0].data_type.clone()), expr: column.clone() };
        let counted = Schema::new(vec![group.field.clone(), field(2, "n", integer.clone())]).unwrap();
        let grouped = Arc::new(Relation::new(counted, RelationNode::Aggregate { input: Arc::clone(&input), groups: vec![group], aggregates: vec![count(false)] }).unwrap());
        let grouped = collect(grouped, &context).await.unwrap();
        assert_eq!(grouped.len(), 3, "{rows:?}");
        for row in &grouped { assert_eq!(row[1], Value::I64(if is_zoned(&row[0]) { 2 } else { 1 }), "{rows:?}"); }

        let counted = Schema::new(vec![field(2, "n", integer.clone())]).unwrap();
        let counted = Arc::new(Relation::new(counted, RelationNode::Aggregate { input: Arc::clone(&input), groups: vec![], aggregates: vec![count(true)] }).unwrap());
        assert_eq!(collect(counted, &context).await.unwrap(), vec![vec![Value::I64(3)]], "{rows:?}");

        for (operator, zoned_rows, local_rows) in [(SetOperator::Intersect, 1, 0), (SetOperator::Except, 0, 2)] {
            let set = Arc::new(Relation::new(schema.clone(), RelationNode::Set {
                left: Arc::clone(&input), right: values(vec![zoned.clone()]), operator, all: false,
            }).unwrap());
            let found = collect(set, &context).await.unwrap();
            let zoned_found = found.iter().filter(|row| is_zoned(&row[0])).count();
            assert_eq!((zoned_found, found.len() - zoned_found), (zoned_rows, local_rows), "{operator:?} of {rows:?}");
        }
    }
}

#[tokio::test]
async fn window_partitions_preserve_distinct_temporal_vector_hashes() {
    let context = context();
    let input = values(vec![Value::DateDay(0), timestamp(-7_200, true), Value::DateMilli(86_400_000)]);
    let output = field(1, "rn", LogicalType::Scalar(ScalarType::I64));
    let schema = Schema::new(input.schema().fields().iter().cloned().chain([output.clone()]).collect()).unwrap();
    let window = Arc::new(Relation::new(schema, RelationNode::Window { input, partition_by: vec![ColumnId(0)], order_by: vec![],
        expressions: vec![WindowExpr { field: output, function: WindowFunction::RowNumber }] }).unwrap());
    let rows = collect(window, &context).await.unwrap();
    assert_eq!(rows.iter().map(|row| row[1].clone()).collect::<Vec<_>>(), [Value::I64(1), Value::I64(1), Value::I64(1)]);
}

#[tokio::test]
async fn temporal_set_probes_keep_zoned_and_local_rows_apart_with_their_multiplicity() {
    let context = context();
    let local = timestamp(0, false);
    let zoned = timestamp(-7_200, true);
    let other = timestamp(1, false);
    let left = values(vec![local.clone(), zoned.clone(), local.clone(), Value::Null, Value::Null, other.clone()]);
    let right = values(vec![zoned.clone(), Value::Null]);

    for (operator, all, expected) in [
        (SetOperator::Intersect, false, vec![zoned.clone(), Value::Null]),
        (SetOperator::Except, false, vec![local.clone(), other.clone()]),
        (SetOperator::Intersect, true, vec![zoned, Value::Null]),
        (SetOperator::Except, true, vec![local.clone(), local, Value::Null, other]),
    ] {
        let set = Arc::new(Relation::new(left.schema().clone(), RelationNode::Set {
            left: Arc::clone(&left), right: Arc::clone(&right), operator, all,
        }).unwrap());
        let expected: Vec<_> = expected.into_iter().map(|value| vec![value]).collect();
        assert_eq!(collect(set, &context).await.unwrap(), expected);
    }
    assert_eq!(context.memory.used_bytes(), 0);
}
