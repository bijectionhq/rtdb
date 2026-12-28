use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
use rtdb_format::trie::TrieConfig;
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{Expr, RelationNode};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::PrepareOptions;
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use {rtdb_value::{time::Interval, error::Result, timestamp::Timestamp}, rtdb_storage_encoding::{ordered::StructFields, id::TableRef, value::Value}};
use tokio_util::sync::CancellationToken;

fn context(options: QueryOptions) -> Arc<QueryContext> {
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::without_partitions(storage, rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 26), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, options, &CancellationToken::new()).unwrap()
}

#[tokio::test]
async fn utf8_concat_supplies_grouping_top_k_and_spilling_sort_keys() {
    use arrow_schema::DataType;

    let context = context(QueryOptions { batch_rows: 1, sort_memory_bytes: 1, ..Default::default() });
    let fixture = "WITH acc AS (SELECT 1 AS _id, 'z' AS name UNION ALL SELECT 2, 'é' \
        UNION ALL SELECT 3, '🦀' UNION ALL SELECT 4, NULL), \
        small AS (SELECT '' AS label UNION ALL SELECT 'β' UNION ALL SELECT 'β' UNION ALL SELECT NULL) ";
    let query = |sql| {
        let sql = format!("{fixture}{sql}");
        let prepared = rtdb_sql::prepare_in(&sql, &rtdb_xtql::Xtql, &context.catalog, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
        PreparedQuery::from_prepared(prepared, &context.memory).unwrap()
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
        let mut cursor = query(sql).execute_columns(Arc::clone(&context), vec![]).await.unwrap();
        let mut actual = Vec::new();
        while let Some(output) = cursor.next_batch().await.unwrap() {
            let batch = output.as_record_batch();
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
    assert!(context.spill_peak_bytes() > 0);
}

#[tokio::test]
async fn sql_concat_and_str_keep_empty_null_and_formatted_parts() {

    let context = context(QueryOptions { batch_rows: 1, ..Default::default() });
    let sql = "SELECT CONCAT(s, 'β', NULL), CONCAT(s), STR(s), CONCAT(s, 42), s || 'β' \
        FROM (VALUES (1, '🦀'), (2, NULL), (3, '')) AS t(i, s) ORDER BY i";
    let prepared = rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, &context.catalog, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
    let query = PreparedQuery::from_prepared(prepared, &context.memory).unwrap();
    let mut cursor = query.execute_columns(Arc::clone(&context), vec![]).await.unwrap();
    let mut actual = Vec::new();
    while let Some(output) = cursor.next_batch().await.unwrap() {
        let batch = output.as_record_batch();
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

async fn sql_rows(context: &Arc<QueryContext>, query: &PreparedQuery) -> Vec<Vec<Value>> {
    let mut cursor = query.execute(Arc::clone(context), vec![]).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.as_record_batch();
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
            RelationNode::Filter { input, predicate } => filters.push(rtdb_eval::Program::bind_builtin(predicate, input.schema()).is_ok()),
            RelationNode::Project { input, expressions } | RelationNode::Extend { input, expressions } => for named in expressions {
                if let Expr::Call { dispatch, .. } = &named.expr {
                    calls.push((dispatch.scalar_id().canonical_name().to_ascii_lowercase(), rtdb_eval::Program::bind_builtin(&named.expr, input.schema()).is_ok()));
                }
            },
            _ => {}
        }
        for child in relation.children() { bindings(child, filters, calls); }
    }
    let context = context(QueryOptions { batch_rows: 1, ..Default::default() });
    let prepare = |sql: &str| PreparedQuery::from_prepared(
        rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, &context.catalog, &PrepareOptions::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap(), &context.memory).unwrap();
    let rows = "(VALUES (1.5, 1234), (-1.0, 7), (2.5, -5), (149.0, -4)) AS t(f, x)";
    let literal = prepare(&format!("SELECT NULLIF(f, -1), ROUND(f, -2) FROM {rows} WHERE x > -5"));
    let computed = prepare(&format!("SELECT NULLIF(f, 0 - 1), ROUND(f, 0 - 2) FROM {rows} WHERE x > 0 - 5"));
    let (mut filters, mut calls) = (Vec::new(), Vec::new());
    bindings(literal.relation(), &mut filters, &mut calls);
    assert_eq!(filters, [true]);
    calls.sort();
    assert_eq!(calls, [("_sql_round".to_owned(), true), ("nullif".to_owned(), true)]);
    let expected = sql_rows(&context, &computed).await;
    assert_eq!(expected.len(), 3);
    assert_eq!(sql_rows(&context, &literal).await, expected);
}

#[tokio::test]
async fn scan_resolves_each_database_at_its_captured_cut() -> Result<()> {
    let memory = MemoryBudget::new(1 << 24);
    let mut databases = BTreeMap::new();
    for (name, cap) in [("xtdb", Timestamp(100)), ("archive", Timestamp(200))] {
        let state = PartitionState::empty(TrieConfig::new(1, 1)?, rtdb_keys::memory::lineage_keys())?;
        let table = TableRef::new("public", "docs");
        let first = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), first, Arc::clone(&memory))?;
        write.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(1))]), Interval::ALL)?;
        state.apply(&write.stage()?)?;
        let key = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(200),
        };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory))?;
        write.put(
            table,
            StructFields::from([("_id".into(), Value::I64(2)), ("v".into(), Value::I64(2))]),
            Interval::ALL,
        )?;
        state.apply(&write.stage()?)?;
        let snapshot = state.value().snapshot().with_system_time_cap(Some(cap))?;
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        databases.insert(
            name.to_owned(),
            DatabaseSnapshot::from_read(
                rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
                storage,
                rtdb_query::open_source,
            ),
        );
    }
    let catalog = CatalogSnapshot::new("xtdb", databases)?;
    let sql = "SELECT (SELECT COUNT(*) FROM xtdb.public.docs) AS current_count, \
                       (SELECT COUNT(*) FROM archive.public.docs) AS archive_count";
    let prepared = rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, &catalog, &PrepareOptions::default(), &memory)?;
    let context = QueryContext::new(
        catalog,
        Arc::clone(&memory),
        Timestamp(300),
        "UTC",
        rtdb_domain::scope::ScopeFilter::Database,
        QueryOptions::default(),
        &CancellationToken::new(),
    )?;
    let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?
        .execute(context, Vec::new())
        .await?;
    let result = cursor.next_batch().await?.unwrap();
    assert_eq!(result.as_record_batch().num_rows(), 1);
    for (index, expected) in [(0, 1), (1, 2)] {
        let value = rtdb_columnar::read_value(
            result.as_record_batch().schema_ref().field(index),
            result.as_record_batch().column(index).as_ref(),
            0,
        )?;
        assert_eq!(value, Value::I64(expected));
    }
    assert!(cursor.next_batch().await?.is_none());
    Ok(())
}
