//! The executor against the meaning of a query in Lean.
//!
//! `RTDB.Query.Exec` generates each query with its SQL text and its answer, and `the_answer` proves that every allowed
//! answer has those rows, in that order where the query is ordered. `rtdb-oracle --emit query_meaning` writes the file.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::read_value;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions, prepare_in};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::value::Value};
use tokio_util::sync::CancellationToken;

const FIXTURE: &str =
    include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../verification/rtdb/RTDB/Query/fixtures/meaning.tsv"));

type Row = Vec<Option<i64>>;

fn context(options: QueryOptions) -> Arc<QueryContext> {
    let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::without_partitions(pool, rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database,
        options, &CancellationToken::new()).unwrap()
}

fn cell(value: Value) -> Option<i64> {
    match value {
        Value::Null => None,
        Value::I64(value) => Some(value),
        value => panic!("the fixture holds nullable 64-bit integers, not {value:?}"),
    }
}

/// The rows of the answer, and the most bytes that the query held in its spill files.
async fn answer(sql: &str, options: QueryOptions) -> Result<(Vec<Row>, u64)> {
    let context = context(options);
    let query = PreparedQuery::from_prepared(prepare_in(sql, &rtdb_xtql::Xtql, &context.catalog, &PrepareOptions::default(), &context.memory)?, &context.memory)?;
    let mut cursor = query.execute(Arc::clone(&context), vec![]).await?;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        let page = page.as_record_batch();
        let schema = page.schema();
        for row in 0..page.num_rows() {
            rows.push(schema.fields().iter().zip(page.columns())
                .map(|(field, array)| read_value(field, array.as_ref(), row).map(cell)).collect::<Result<_>>()?);
        }
    }
    Ok((rows, context.spill_peak_bytes()))
}

fn expected(text: &str) -> Vec<Row> {
    let cell = |text: &str| if text == "NULL" { None } else { Some(text.parse().unwrap()) };
    text.split(';').filter(|row| !row.is_empty()).map(|row| row.split(',').map(cell).collect()).collect()
}

/// Runs every query of the fixture with `options`, which cut the work and may change no answer. Returns how many spilled.
async fn check(options: impl Fn() -> QueryOptions) -> usize {
    let (mut wrong, mut spilled) = (Vec::new(), 0);
    for (index, line) in FIXTURE.lines().enumerate() {
        let [order, rows, sql] = line.split('\t').collect::<Vec<_>>()[..] else { panic!("line {}: {line}", index + 1) };
        let ordered = order == "ordered";
        let mut expected = expected(rows);
        if !ordered { expected.sort_unstable(); }
        match answer(sql, options()).await {
            Ok((mut rows, bytes)) => {
                spilled += usize::from(bytes > 0);
                if !ordered { rows.sort_unstable(); }
                if rows != expected { wrong.push(format!("line {}: {rows:?}, not {expected:?}\n{sql}", index + 1)); }
            }
            Err(error) => wrong.push(format!("line {}: {error:?}\n{sql}", index + 1)),
        }
    }
    assert!(wrong.is_empty(), "{} wrong answers:\n{}", wrong.len(), wrong.iter().take(8).cloned().collect::<Vec<_>>().join("\n\n"));
    spilled
}

#[tokio::test]
async fn every_query_answers_what_its_meaning_allows() { check(QueryOptions::default).await; }

#[tokio::test]
async fn an_answer_does_not_depend_on_the_length_of_a_page() {
    check(|| QueryOptions { batch_rows: 1, ..Default::default() }).await;
}

#[tokio::test]
async fn an_answer_does_not_depend_on_what_is_spilled() {
    let spilled = check(|| QueryOptions { batch_rows: 2, sort_memory_bytes: 1, top_k_rows: 0, join_build_rows: 1,
        materialized_spill_rows: 1, materialized_memory_bytes: 1, ..Default::default() }).await;
    assert!(spilled >= 200, "only {spilled} queries spilled");
}

#[tokio::test]
async fn count_of_an_unordered_union_page_is_fixed_across_batch_sizes() {
    let union = "SELECT x FROM (VALUES (0), (1), (1)) a(x) WHERE x <> 0
                 UNION ALL SELECT x FROM (VALUES (2), (0), (2)) b(x) WHERE x <> 0";
    for (bounds, count) in [("", 4), ("LIMIT 0", 0), ("LIMIT 2 OFFSET 1", 2), ("LIMIT 3 OFFSET 3", 1), ("OFFSET 5", 0)] {
        let sql = format!("SELECT COUNT(*) FROM ({union} {bounds}) q");
        for batch_rows in [1, 2, 8] {
            let (rows, _) = answer(&sql, QueryOptions { batch_rows, ..Default::default() }).await.unwrap();
            assert_eq!(rows, [vec![Some(count)]], "{sql} at batch size {batch_rows}");
        }
    }
}
