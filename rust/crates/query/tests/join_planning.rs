mod support;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, JoinKind, NamedExpr, PreparedStatement, Relation, RelationNode, Schema, Statement};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

fn input<const N: usize>(fields: [(u32, &str); N], rows: impl IntoIterator<Item = [i64; N]>) -> Arc<Relation> {
    let fields = fields.map(|(id, name)| Field {
        id: ColumnId(id), name: format!("{name}_{id}"), qualifier: None,
        qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64),
    });
    let schema = Schema::new(fields.to_vec()).unwrap();
    let rows = rows.into_iter().map(|row| row.into_iter().map(|value| Expr::Literal(Value::I64(value))).collect()).collect();
    Arc::new(Relation::new(schema, RelationNode::Values { rows }).unwrap())
}

#[tokio::test]
async fn a_smaller_late_build_keeps_payload_columns_and_avoids_spilling_the_intermediate() {
    let a = input([(0, "key"), (10, "tag")], [[1, 101]]);
    let b = input([(1, "key"), (11, "tag"), (3, "late_key")],
        (0..12).map(|index| [1 + index % 2, 200 + index, 4 + index % 2]));
    let c = input([(2, "key"), (12, "tag")], [[4, 301], [5, 302]]);
    let a_b = Expr::binary(BinaryOp::Eq, a.schema().fields()[0].expression(), b.schema().fields()[0].expression());
    // A separate key connects C only after the A–B join, leaving a smaller right build for the second join.
    let b_c = Expr::binary(BinaryOp::Eq, b.schema().fields()[2].expression(), c.schema().fields()[0].expression());
    let first = Arc::new(Relation::join(a, b, JoinKind::Inner, Some(a_b)).unwrap());
    let joined = Arc::new(Relation::join(first, c, JoinKind::Inner, Some(b_c)).unwrap());
    let output = joined.schema().fields().iter().filter(|field| field.id != ColumnId(3))
        .map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect();
    let relation = Arc::new(joined.project(output).unwrap());

    for threshold in [2, 0] {
        let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
        let memory = MemoryBudget::new(1 << 26);
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(32, true, false).unwrap();
        let observation = rtdb_query::Observation { tracer: Some(tracer.clone()), ..rtdb_query::Observation::unobserved() };
        let context = QueryContext::observed(catalog, observation, memory, Timestamp(0), "UTC",
            rtdb_domain::scope::ScopeFilter::Database,
            QueryOptions { join_build_rows: threshold, ..Default::default() }, &CancellationToken::new()).unwrap();
        let statement = PreparedStatement { statement: Statement::Query(Arc::clone(&relation)), parameter_types: BTreeMap::new(),
            source: String::new(), notices: vec![], settings: Default::default() };
        let prepared = PreparedQuery::from_prepared_in(statement, &context.catalog, &context.memory).unwrap();
        assert_eq!(prepared.schema(), relation.schema());

        let mut rows = Vec::new();
        let mut cursor = prepared.execute(Arc::clone(&context), vec![]).await.unwrap();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() {
                let values: [i64; 6] = std::array::from_fn(|column| {
                    let value = read_value(batch.schema().field(column), batch.column(column).as_ref(), row).unwrap();
                    let Value::I64(value) = value else { panic!("Expected an I64 payload"); };
                    value
                });
                rows.push(values);
            }
        }
        drop(cursor);
        tracer.close();
        rows.sort_unstable();
        assert_eq!(rows, (0..12).step_by(2).map(|offset| [1, 101, 1, 200 + offset, 4, 301]).collect::<Vec<_>>());
        assert_eq!(context.spill_peak_bytes() > 0, threshold == 0);
        support::assert_spill_released(|| context.spill_bytes()).await;

        let mut saw_late_build = false;
        while let Some(span) = receiver.next().await {
            if span.name != "query.cursor.inner-join" { continue; }
            let attributes: BTreeMap<_, _> = span.attributes().collect();
            if attributes.get("cursor.join.build_side") == Some(&"right") {
                assert_eq!(attributes["cursor.join.build_reason"], "smaller-input");
                assert_eq!(attributes["cursor.join.estimated_build_rows"], "2");
                assert_eq!(attributes["cursor.join.estimated_probe_rows"], "6");
                assert_eq!(attributes["cursor.row_count"], "6");
                saw_late_build = true;
            }
        }
        assert!(saw_late_build);
    }
}
