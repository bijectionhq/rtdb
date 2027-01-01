
mod support;

use rtdb_storage_encoding::ordered::StructFields;
use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use {rtdb_value::{time::Interval, error::Result, timestamp::Timestamp}, rtdb_storage_encoding::{id::{Keyword, TableRef}, value::Value}};
use tokio_util::sync::CancellationToken;

fn id(number: u8) -> Value { let mut bytes = [0; 16]; bytes[15] = number; Value::Uuid(bytes) }
fn join_tables(id: impl Fn(u8) -> Value) -> PartitionState {
    let memory = MemoryBudget::new(1 << 27);
    let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let mut tx = TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(0), system_time: Timestamp(1) }, memory).unwrap();
    for (table, column, values) in [("foo", "v", vec!["x", "y"]), ("bar", "w", vec!["x", "z", "y"])] {
        for (index, value) in values.iter().enumerate() {
            tx.put(TableRef::new("public", table), StructFields::from([("_id".into(), id(index as u8 + 1)), (column.into(), Value::Utf8((*value).into()))]), Interval::ALL).unwrap();
        }
    }
    state.apply(&tx.stage().unwrap()).unwrap();
    state
}
fn context() -> Arc<QueryContext> {
    capture(join_tables(id), BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()))
}
fn capture(state: PartitionState, pool: BufferPool) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(pool), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(2), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions { batch_rows: 1, ..Default::default() }, &CancellationToken::new()).unwrap()
}
async fn rows(context: &Arc<QueryContext>, sql: &str) -> Result<Vec<StructFields<Value>>> {
    let prepared = PreparedQuery::from_prepared(prepare(sql, &context.catalog, &PrepareOptions::default())?, &context.memory)?;
    let mut cursor = prepared.execute(Arc::clone(context), vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() {
            rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, array)| Ok((field.name().clone(), read_value(field, array.as_ref(), row)?))).collect::<Result<_>>()?);
        }
    }
    Ok(rows)
}
fn scan<'a>(rows: &'a [StructFields<Value>], name: &str) -> &'a StructFields<Value> {
    rows.iter().find(|row| row["op"] == Value::Keyword(Keyword::from_name("scan")) && row["attributes"].field("scan_source") == Some(&Value::Utf8(format!("public.{name}")))).unwrap()
}
fn entry<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    let Value::Struct(fields) = value else { panic!("Expected pushdown struct") };
    fields.get(key).filter(|v| !matches!(v, Value::Null))
}
fn filters(row: &StructFields<Value>) -> Vec<Value> {
    let Value::List(values) = &row["pushdowns"] else { panic!("Expected actual scan pushdowns") };
    values.clone().into_values()
}

#[tokio::test]
async fn live_probe_gets_exact_iids_without_a_page_bloom() {
    let context = context();
    let measured = rows(&context, "EXPLAIN ANALYZE SELECT f.v, b.w FROM foo f JOIN bar b ON f._id = b._id").await.unwrap();
    assert_eq!(scan(&measured, "foo")["pushdowns"], Value::Null);
    let probe = scan(&measured, "bar");
    assert_eq!(probe["row_count"], Value::I64(2));
    let filters = filters(probe); assert_eq!(filters.len(), 1);
    assert_eq!(entry(&filters[0], "column"), Some(&Value::Utf8("_id".into())));
    assert_eq!(entry(entry(&filters[0], "iids").unwrap(), "count"), Some(&Value::I64(2)));
    assert_eq!(entry(&filters[0], "bloom_filter"), None);
    let result = rows(&context, "SELECT f.v, b.w FROM foo f JOIN bar b ON f._id = b._id ORDER BY f.v").await.unwrap();
    assert_eq!(result, [BTreeMap::from([("v".into(), Value::Utf8("x".into())), ("w".into(), Value::Utf8("x".into()))]), BTreeMap::from([("v".into(), Value::Utf8("y".into())), ("w".into(), Value::Utf8("z".into()))])]);
    assert_eq!(context.memory.used_bytes(), 0); assert_eq!(context.spill_bytes(), 0);
}

#[tokio::test]
async fn persisted_probe_keeps_the_page_bloom_through_a_rename() {
    use rtdb_query::test_storage::{Pages, persist};
    let state = join_tables(id);
    let store = rtdb_unit_store::memory::writer();
    persist(&state, &store, Pages::Leaves, true).await;
    let context = capture(state, BufferPool::new(store, 1 << 24, rtdb_effects::system::monotonic()));
    let sql = "SELECT f.v, b.x FROM foo f JOIN (SELECT w AS x FROM bar) b ON f.v = b.x";
    let measured = rows(&context, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap();
    let filters = filters(scan(&measured, "bar"));
    assert_eq!(entry(&filters[0], "column"), Some(&Value::Utf8("w".into())));
    assert_eq!(entry(&filters[0], "iids"), None);
    assert!(matches!(entry(entry(&filters[0], "bloom_filter").unwrap(), "cardinality"), Some(Value::I64(n)) if *n > 0));
    assert_eq!(rows(&context, sql).await.unwrap().len(), 2);
}

#[tokio::test]
async fn stored_integer_ids_keep_exact_candidates_without_a_page_bloom() {
    use rtdb_query::test_storage::{Pages, persist};
    let state = join_tables(|n| Value::I64(i64::from(n)));
    let store = rtdb_unit_store::memory::writer();
    persist(&state, &store, Pages::Leaves, true).await;
    let context = capture(state, BufferPool::new(store, 1 << 24, rtdb_effects::system::monotonic()));
    let sql = "SELECT f.v, b.w FROM foo f JOIN bar b ON f._id = b._id";
    let measured = rows(&context, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap();
    let filters = filters(scan(&measured, "bar"));
    assert_eq!(filters.len(), 1);
    assert_eq!(entry(&filters[0], "bloom_filter"), None);
    assert_eq!(entry(entry(&filters[0], "iids").unwrap(), "count"), Some(&Value::I64(2)));
    assert_eq!(rows(&context, sql).await.unwrap().len(), 2);
}

#[tokio::test]
async fn live_non_id_keys_and_unadvanced_joins_have_no_page_filters() {
    let context = context();
    let measured = rows(&context, "EXPLAIN ANALYZE SELECT f.v, b.x FROM foo f JOIN (SELECT w AS x FROM bar) b ON f.v = b.x").await.unwrap();
    assert_eq!(scan(&measured, "bar")["pushdowns"], Value::Null);
    assert_eq!(scan(&measured, "bar")["row_count"], Value::I64(3));
    for sql in ["EXPLAIN ANALYZE SELECT * FROM foo", "EXPLAIN ANALYZE SELECT f.v FROM foo f JOIN bar b ON f._id = b._id LIMIT 0"] {
        assert!(rows(&context, sql).await.unwrap().iter().all(|row| row["pushdowns"] == Value::Null));
    }
    assert_eq!(context.memory.used_bytes(), 0); assert_eq!(context.spill_bytes(), 0);
}

#[tokio::test]
async fn empty_build_retains_empty_iid_descriptor_and_outer_joins_keep_unmatched_rows() {
    let context = context();
    let measured = rows(&context, "EXPLAIN ANALYZE SELECT f.v FROM (SELECT * FROM foo WHERE v = 'absent') f JOIN bar b ON f._id = b._id").await.unwrap();
    let empty_filters = filters(scan(&measured, "bar"));
    assert_eq!(entry(entry(&empty_filters[0], "iids").unwrap(), "count"), Some(&Value::I64(0)));
    for (join, count) in [("LEFT JOIN", 2), ("RIGHT JOIN", 3), ("FULL JOIN", 5)] {
        let sql = format!("SELECT f.v, b.w FROM foo f {join} bar b ON f.v = 'absent' AND f._id = b._id");
        assert_eq!(rows(&context, &sql).await.unwrap().len(), count);
        let measured = rows(&context, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap();
        let probe = scan(&measured, if join == "LEFT JOIN" { "foo" } else { "bar" });
        let filters = filters(probe); assert_eq!(filters.len(), 1);
        assert_eq!(entry(&filters[0], "bloom_filter"), None);
        assert_eq!(entry(entry(&filters[0], "iids").unwrap(), "count"), Some(&Value::I64(0)));
    }
    assert_eq!(context.memory.used_bytes(), 0); assert_eq!(context.spill_bytes(), 0);
}

#[tokio::test]
async fn cancellation_drops_probe_filters_and_build_spool() {
    for join_build_rows in [0, 100_000] {
        let base = context();
        let context = QueryContext::new(base.catalog.clone(), MemoryBudget::new(1 << 27), Timestamp(2), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions { join_build_rows, ..base.options.clone() }, &CancellationToken::new()).unwrap();
        let prepared = PreparedQuery::from_prepared(prepare("SELECT f.v, b.w FROM foo f JOIN bar b ON f._id = b._id", &context.catalog, &PrepareOptions::default()).unwrap(), &context.memory).unwrap();
        let mut cursor = prepared.execute(Arc::clone(&context), vec![]).await.unwrap();
        drop(cursor.next_batch().await.unwrap().unwrap());
        assert!(context.memory.used_bytes() > 0);
        assert_eq!(context.spill_peak_bytes() > 0, join_build_rows == 0);
        context.cancellation.cancel();
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.query-operators/query-cancelled");
        drop(cursor); drop(prepared);
        support::assert_spill_released(|| context.spill_bytes()).await;
        assert_eq!(context.memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn builds_exceeding_the_threshold_disable_filters_without_changing_join_rows() {
    let base = context();
    let context = QueryContext::new(base.catalog.clone(), MemoryBudget::new(1 << 27), Timestamp(2), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions { join_build_rows: 1, batch_rows: 1, ..Default::default() }, &CancellationToken::new()).unwrap();
    let sql = "SELECT f.v, b.w FROM foo f JOIN bar b ON f._id = b._id";
    assert_eq!(rows(&context, sql).await.unwrap().len(), 2);
    let measured = rows(&context, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap();
    assert!(measured.iter().all(|row| row["pushdowns"] == Value::Null));
    assert_eq!(scan(&measured, "bar")["row_count"], Value::I64(3));
    assert_eq!(context.memory.used_bytes(), 0); assert_eq!(context.spill_bytes(), 0);
}

#[tokio::test]
async fn inherited_join_filters_stop_before_row_bounds_and_window_evaluation() {
    let context = context();
    for bounds in ["LIMIT 1", "OFFSET 2 LIMIT 1"] {
        let sql = format!("SELECT b._id FROM (SELECT * FROM foo WHERE v = 'y') f JOIN (SELECT _id FROM bar ORDER BY _id {bounds}) b ON f._id = b._id");
        assert!(rows(&context, &sql).await.unwrap().is_empty(), "{sql}");
        let measured = rows(&context, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap();
        assert_eq!(scan(&measured, "bar")["pushdowns"], Value::Null);
    }
    let sql = "SELECT b.rn FROM (SELECT * FROM foo WHERE v = 'y') f JOIN (SELECT _id, row_number() OVER (ORDER BY _id) rn FROM bar) b ON f._id = b._id";
    assert_eq!(rows(&context, sql).await.unwrap(), [BTreeMap::from([("rn".into(), Value::I64(2))])]);
    assert_eq!(scan(&rows(&context, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap(), "bar")["pushdowns"], Value::Null);
}

#[tokio::test]
async fn a_scalar_subquery_sees_every_match_so_that_it_can_refuse_a_second_one() {
    let context = context();
    // The one literal row is the build side, so the join sends `q` a filter on `x` and on `w`. The filter that `bar`
    // reports on `x` shows that. The single join keeps `bar` whole, so its own entry on `_id` leaves out nothing. Were `foo` to get the one on `w` too, the scan could skip a second match of an id, and
    // the single join would give an answer where it owes a refusal.
    let sql = "EXPLAIN ANALYZE SELECT q.id FROM (VALUES ('x')) AS f(v) JOIN (SELECT b._id AS id, b.w AS x, (SELECT c.v FROM foo c WHERE c._id = b._id) AS w FROM bar b) q ON f.v = q.x AND f.v = q.w";
    let measured = rows(&context, sql).await.unwrap();
    let depth = |op: &str| {
        let row = measured.iter().find(|row| row["op"] == Value::Keyword(Keyword::from_name(op))).unwrap_or_else(|| panic!("{op}"));
        let Value::Utf8(depth) = &row["depth"] else { panic!("Expected a depth") };
        depth.len()
    };
    assert!(depth("inner-join") < depth("single-join"), "the filter must come from above the single join");
    let bar = filters(scan(&measured, "bar"));
    let [kept, filtered] = bar.as_slice() else { panic!("{bar:?}") };
    assert_eq!(entry(kept, "column"), Some(&Value::Utf8("_id".into())));
    assert_eq!(entry(kept, "bloom_filter"), None);
    assert_eq!(entry(entry(kept, "iids").unwrap(), "count"), Some(&Value::I64(0)));
    assert_eq!(entry(filtered, "column"), Some(&Value::Utf8("w".into())));
    assert!(entry(filtered, "bloom_filter").is_some());
    assert_eq!(scan(&measured, "foo")["pushdowns"], Value::Null);
}

#[tokio::test]
async fn a_filter_on_a_group_key_reaches_the_rows_of_the_groups() {
    let context = context();
    let sql = "SELECT g.n FROM (VALUES ('y')) AS f(v) JOIN (SELECT w AS k, count(*) AS n FROM bar GROUP BY w) g ON f.v = g.k";
    assert_eq!(rows(&context, sql).await.unwrap(), [BTreeMap::from([("n".into(), Value::I64(1))])]);
    let bar = filters(scan(&rows(&context, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap(), "bar"));
    assert_eq!(entry(&bar[0], "column"), Some(&Value::Utf8("w".into())));
    let ungrouped = "SELECT g.n FROM (VALUES (2)) AS f(v) JOIN (SELECT count(*) AS n FROM bar) g ON f.v = g.n";
    assert!(rows(&context, ungrouped).await.unwrap().is_empty());
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
