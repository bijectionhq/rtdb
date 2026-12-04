use super::*;
use rtdb_columnar::MemoryBudget;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_query_functions::parameters::BoundParameters;
use rtdb_query_operators::expression_execution::OuterRows;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_types::Timestamp;
use tokio_util::sync::CancellationToken;
use crate::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};

fn execution() -> Execution {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::new(Arc::new(MemoryStore::default()),1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)]),false).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(1 << 26),Timestamp(0),"UTC",QueryOptions { batch_rows: 1,..Default::default() },&CancellationToken::new()).unwrap();
    Execution { parameters: Arc::new(BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),context,bindings: None,analysis: None }
}

#[tokio::test]
async fn utf8_concat_supplies_grouping_top_k_and_spilling_sort_keys() {
    use arrow_schema::DataType;
    use rtdb_sql::PrepareOptions;
    use crate::PreparedQuery;

    let mut execution = execution();
    Arc::get_mut(&mut execution.context).unwrap().options.sort_memory_bytes = 1;
    let fixture = "WITH acc AS (SELECT 1 AS _id, 'z' AS name UNION ALL SELECT 2, 'é' \
        UNION ALL SELECT 3, '🦀' UNION ALL SELECT 4, NULL), \
        small AS (SELECT '' AS label UNION ALL SELECT 'β' UNION ALL SELECT 'β' UNION ALL SELECT NULL) ";
    let query = |sql| {
        let sql = format!("{fixture}{sql}");
        let prepared = rtdb_sql::prepare(&sql, &execution.context.catalog, &PrepareOptions::default()).unwrap();
        PreparedQuery::from_prepared(prepared, &execution.context.memory).unwrap()
    };
    let text = |value: &str| Value::Utf8(value.into());
    let cases = [
        ("SELECT a._id, a.name || b.label AS nn FROM acc a JOIN small b ON true ORDER BY nn DESC NULLS LAST LIMIT 5",
            vec![DataType::Int64, DataType::Utf8],
            vec![vec![Value::I64(3), text("🦀β")], vec![Value::I64(3), text("🦀β")], vec![Value::I64(3), text("🦀")],
                vec![Value::I64(2), text("éβ")], vec![Value::I64(2), text("éβ")]]),
        ("SELECT a.name || b.label AS k, COUNT(*) FROM acc a JOIN small b ON true GROUP BY a.name || b.label \
            ORDER BY 2 DESC, 1 NULLS LAST LIMIT 5",
            vec![DataType::Utf8, DataType::Int64],
            vec![vec![Value::Null, Value::I64(7)], vec![text("zβ"), Value::I64(2)], vec![text("éβ"), Value::I64(2)],
                vec![text("🦀β"), Value::I64(2)], vec![text("z"), Value::I64(1)]]),
        ("SELECT COUNT(*) FROM (SELECT a.name || b.label AS nn FROM acc a JOIN small b ON true ORDER BY nn DESC OFFSET 10) x",
            vec![DataType::Int64], vec![vec![Value::I64(6)]]),
    ];
    for (sql, types, expected) in cases {
        let mut cursor = query(sql).execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
        let mut actual = Vec::new();
        while let Some(output) = cursor.next_batch().await.unwrap() {
            let batch = output.batch();
            let schema = batch.schema();
            assert!(schema.fields().iter().map(|field| field.data_type()).eq(&types));
            for row in 0..batch.num_rows() {
                actual.push(schema.fields().iter().zip(batch.columns()).map(|(field, array)| {
                    rtdb_columnar::read_value(field, array.as_ref(), row).unwrap()
                }).collect::<Vec<_>>());
            }
        }
        assert_eq!(actual, expected, "{sql}");
    }
    assert!(execution.context.spill_peak_bytes() > 0);
}

#[tokio::test]
async fn sql_concat_and_str_keep_empty_null_and_formatted_parts() {
    use rtdb_sql::PrepareOptions;
    use crate::PreparedQuery;

    let execution = execution();
    let sql = "SELECT CONCAT(s, 'β', NULL), CONCAT(s), STR(s), CONCAT(s, 42), s || 'β' \
        FROM (VALUES (1, '🦀'), (2, NULL), (3, '')) AS t(i, s) ORDER BY i";
    let prepared = rtdb_sql::prepare(sql, &execution.context.catalog, &PrepareOptions::default()).unwrap();
    let query = PreparedQuery::from_prepared(prepared, &execution.context.memory).unwrap();
    let mut cursor = query.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
    let mut actual = Vec::new();
    while let Some(output) = cursor.next_batch().await.unwrap() {
        let batch = output.batch();
        let schema = batch.schema();
        for row in 0..batch.num_rows() {
            actual.push(schema.fields().iter().zip(batch.columns()).map(|(field, array)| {
                rtdb_columnar::read_value(field, array.as_ref(), row).unwrap()
            }).collect::<Vec<_>>());
        }
    }
    let text = |value: &str| Value::Utf8(value.into());
    assert_eq!(actual, [
        vec![text("🦀β"), text("🦀"), text("🦀"), text("🦀42"), text("🦀β")],
        vec![text("β"), text(""), text(""), text("42"), Value::Null],
        vec![text("β"), text(""), text(""), text("42"), text("β")],
    ]);
}

async fn sql_rows(execution: &Execution, query: &crate::PreparedQuery) -> Vec<Vec<Value>> {
    let mut cursor = query.execute(Arc::clone(&execution.context), vec![]).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            rows.push(batch.schema().fields().iter().zip(batch.columns())
                .map(|(field, array)| rtdb_columnar::read_value(field, array.as_ref(), row).unwrap()).collect());
        }
    }
    rows
}

#[tokio::test]
async fn sql_negative_numeric_literals_reach_the_kernels_that_take_literals_and_answer_as_their_negations() {
    fn bindings(relation: &rtdb_plan::Relation, filters: &mut Vec<bool>, calls: &mut Vec<(String, bool)>) {
        match relation.node() {
            RelationNode::Filter { input, predicate } => filters.push(rtdb_query_functions::Predicate::bind(predicate, input.schema()).is_some()),
            RelationNode::Project { input, expressions } | RelationNode::Extend { input, expressions } => for named in expressions {
                if let Expr::Call { name, .. } = &named.expr {
                    calls.push((name.to_ascii_lowercase(), rtdb_query_functions::Projection::bind(&named.expr, input.schema()).is_some()));
                }
            },
            _ => {}
        }
        for child in relation.children() { bindings(child, filters, calls); }
    }
    let execution = execution();
    let prepare = |sql: &str| crate::PreparedQuery::from_prepared(
        rtdb_sql::prepare(sql, &execution.context.catalog, &rtdb_sql::PrepareOptions::default()).unwrap(), &execution.context.memory).unwrap();
    let rows = "(VALUES (1.5, 1234), (-1.0, 7), (2.5, -5), (149.0, -4)) AS t(f, x)";
    let literal = prepare(&format!("SELECT NULLIF(f, -1), ROUND(f, -2) FROM {rows} WHERE x > -5"));
    let computed = prepare(&format!("SELECT NULLIF(f, 0 - 1), ROUND(f, 0 - 2) FROM {rows} WHERE x > 0 - 5"));
    let (mut filters, mut calls) = (Vec::new(), Vec::new());
    bindings(literal.relation(), &mut filters, &mut calls);
    assert_eq!(filters, [true]);
    calls.sort();
    assert_eq!(calls, [("nullif".to_owned(), true), ("round".to_owned(), true)]);
    let expected = sql_rows(&execution, &computed).await;
    assert_eq!(expected.len(), 3);
    assert_eq!(sql_rows(&execution, &literal).await, expected);
}

#[tokio::test]
async fn sql_entity_sort_key_borrows_exact_bound_ids_without_caching_scalar_values() {
    use rtdb_query_operators::EmittedRelation;
    use arrow_array::RecordBatch;
    use rtdb_columnar::{OwnedBatch, build_array, execution_type, to_field};
    use rtdb_sql::PrepareOptions;
    use rtdb_types::{EntityId, Keyword};

    let sql = "SELECT ENTITY_SORT_KEY($1) AS sort_key FROM (VALUES (0), (1)) AS t(i)";
    let cases = [
        (Value::Utf8("outside".into()), Value::Utf8("東京".into())),
        (Value::I16(7), Value::I16(-128)),
        (Value::U8(7), Value::U8(u8::MAX)),
        (
            Value::Keyword(Keyword::from_name("outside")),
            Value::Keyword(Keyword::from_name(":ns/東京")),
        ),
        (Value::Uuid([0; 16]), Value::Uuid([0xa5; 16])),
        (Value::Utf8("outside".into()), Value::Null),
        (Value::Binary(vec![0]), Value::Binary(vec![4])),
    ];
    for (outside, selected) in cases {
        let mut execution = execution();
        let memory = &execution.context.memory;
        let catalog = &execution.context.catalog;
        let prepared = rtdb_sql::prepare(sql, catalog, &PrepareOptions::default()).unwrap();
        let query = crate::PreparedQuery::from_prepared(prepared, memory).unwrap();
        assert!(!query.is_parameter_projection());
        let ty = outside.logical_type().maybe();
        let expected = match &selected {
            Value::Null => Ok(Value::Null),
            Value::U8(value) => Ok(Value::Binary(
                EntityId::Integer(i64::from(*value as i8)).handle_bytes(),
            )),
            value => value.entity_id().map(|id| Value::Binary(id.handle_bytes())),
        };
        let fields = arrow_schema::Schema::new(vec![to_field("arg", &ty).unwrap()]);
        let array = build_array(&ty, &[outside, selected]).unwrap();
        let arguments = OwnedBatch::new(
            RecordBatch::try_new(Arc::new(fields), vec![array]).unwrap(),
            memory,
        )
        .unwrap();
        execution.parameters = Arc::new(
            BoundParameters::from_arrow(arguments, 1, vec![execution_type(&ty)], memory).unwrap(),
        );
        let runtime = EmittedRelation::derive(
            Arc::clone(query.relation()),
            execution.parameters.types(),
            memory,
        )
        .unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution.clone())
            .await
            .unwrap()
            .unwrap();
        match expected {
            Ok(expected) => {
                let mut rows = 0;
                while let Some(batch) = cursor.next_batch().await.unwrap() {
                    for row in 0..batch.len {
                        assert_eq!(batch.columns[0].value(row).unwrap(), expected);
                        rows += 1;
                    }
                }
                assert_eq!(rows, 2);
                assert!(execution.parameters.evaluator().known(0).is_none());
            }
            Err(expected) => {
                let error = cursor.next_batch().await.err().unwrap();
                assert_eq!(
                    (error.code, error.message),
                    (expected.code, expected.message)
                );
            }
        }
    }
}
