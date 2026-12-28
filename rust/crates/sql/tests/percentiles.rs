mod support;

use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Schema, Statement};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 25), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions { batch_rows: 1, sort_memory_bytes: 128, ..Default::default() }, &CancellationToken::new()).unwrap()
}

async fn query(sql: &str, parameters: Vec<Value>) -> Result<(Schema, Vec<Vec<Value>>)> {
    let context = context();
    let Statement::Query(relation) = prepare(sql, &context.catalog, &PrepareOptions::default())?.statement else { panic!("expected query") };
    let mut cursor = PreparedQuery::new(relation)?.execute(Arc::clone(&context), parameters).await?;
    let schema = cursor.runtime_schema().clone();
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        for row in 0..page.as_record_batch().num_rows() {
            rows.push(page.as_record_batch().schema().fields().iter().zip(page.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    drop(cursor);
    support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), 0);
    Ok((schema, rows))
}

#[tokio::test]
async fn continuous_interpolates_and_discrete_selects_a_sorted_value_in_both_directions() {
    let (schema, rows) = query("SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY n), PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY n DESC) AS test_output_2, PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY n), PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY n DESC) AS test_output_4 FROM (VALUES (40), (10), (30), (20), (NULL)) t(n)", vec![]).await.unwrap();
    assert_eq!(rows, [vec![Value::F64(17.5), Value::F64(32.5), Value::I64(10), Value::I64(40)]]);
    assert_eq!(schema.fields()[0].data_type, LogicalType::Scalar(ScalarType::F64).maybe());
    assert_eq!(schema.fields()[2].data_type, LogicalType::Scalar(ScalarType::I64).maybe());
}

#[tokio::test]
async fn percentile_filter_preserves_trailing_groups_and_excludes_null_input() {
    let (_, rows) = query("SELECT dept, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY salary) FILTER (WHERE active), PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY salary) FILTER (WHERE active), COUNT(*) FROM (VALUES ('a',10,TRUE),('a',20,FALSE),('a',30,TRUE),('a',NULL,TRUE),('b',40,FALSE),('b',50,FALSE),('c',NULL,TRUE)) t(dept,salary,active) GROUP BY dept ORDER BY dept", vec![]).await.unwrap();
    assert_eq!(rows, [vec![Value::Utf8("a".into()), Value::F64(20.0), Value::I64(10), Value::I64(4)], vec![Value::Utf8("b".into()), Value::Null, Value::Null, Value::I64(2)], vec![Value::Utf8("c".into()), Value::Null, Value::Null, Value::I64(1)]]);
}

#[tokio::test]
async fn discrete_preserves_text_and_decimal_values_while_continuous_emits_double() {
    assert_eq!(query("SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY s), PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY s DESC) AS test_output_2 FROM (VALUES ('z'),('a'),('m'),(NULL)) t(s)", vec![]).await.unwrap().1, [vec![Value::Utf8("m".into()), Value::Utf8("m".into())]]);
    let (schema, rows) = query("SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY d), PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY d) FROM (VALUES (CAST(1 AS DECIMAL(8,2))), (CAST(2 AS DECIMAL(8,2)))) t(d)", vec![]).await.unwrap();
    let decimal = rtdb_storage_encoding::decimal_text::DecimalValue::new(100i128.to_be_bytes().to_vec(), 8, 2, 128).unwrap();
    assert_eq!(rows, [vec![Value::Decimal(decimal.clone()), Value::F64(1.5)]]);
    assert_eq!(schema.fields()[0].data_type, Value::Decimal(decimal).logical_type().maybe());
}

#[tokio::test]
async fn a_percentile_over_a_decimal_sum_holds_its_digits() {
    let input = "(SELECT SUM(n) AS n FROM (VALUES (CAST(9 AS DECIMAL(1,0))), (CAST(9 AS DECIMAL(1,0)))) t(n)) s";
    assert_eq!(query(&format!("SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n) FROM {input}"), vec![]).await.unwrap().1, [vec![Value::F64(18.0)]]);
    assert_eq!(query(&format!("SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY n) FROM {input}"), vec![]).await.unwrap().1,
        [vec![Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(18i128.to_be_bytes().to_vec(), 38, 0, 128).unwrap())]]);
}

#[tokio::test]
async fn fraction_parameters_keep_lexical_positions_and_rebind_for_each_execution() {
    let context = context();
    let statement = prepare("SELECT PERCENTILE_CONT(?) WITHIN GROUP (ORDER BY n) FILTER (WHERE n > ?), PERCENTILE_DISC(?) WITHIN GROUP (ORDER BY n DESC) FROM (VALUES (10),(20),(30),(40)) t(n)", &context.catalog, &PrepareOptions::default()).unwrap();
    assert_eq!(statement.parameter_types.keys().copied().collect::<Vec<_>>(), [0, 1, 2]);
    let Statement::Query(relation) = statement.statement else { panic!("expected query") };
    assert_eq!(relation.parameter_count(), 3);
    let prepared = PreparedQuery::new(relation).unwrap();
    for (fraction, expected) in [(0.0, [Value::F64(20.0), Value::I64(40)]), (1.0, [Value::F64(40.0), Value::I64(10)])] {
        let mut cursor = prepared.execute(Arc::clone(&context), vec![Value::F64(fraction), Value::I64(10), Value::F64(fraction)]).await.unwrap();
        let page = cursor.next_batch().await.unwrap().unwrap();
        let values = page.as_record_batch().schema().fields().iter().zip(page.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), 0).unwrap()).collect::<Vec<_>>();
        assert_eq!(values, expected);
        assert!(cursor.next_batch().await.unwrap().is_none());
    }
    support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), 0);
}

#[tokio::test]
async fn global_empty_and_all_null_inputs_emit_null_with_declared_factory_types() {
    for source in ["(VALUES (CAST(NULL AS BIGINT))) t(n)", "(SELECT 1 AS n WHERE FALSE) t"] {
        let (schema, rows) = query(&format!("SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n), PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY n) FROM {source}"), vec![]).await.unwrap();
        assert_eq!(rows, [vec![Value::Null, Value::Null]]);
        assert_eq!(schema.fields()[0].data_type, LogicalType::Scalar(ScalarType::F64).maybe());
    }
    let (schema, rows) = query("SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY _valid_from) FROM pg_catalog.pg_namespace", vec![]).await.unwrap();
    assert_eq!(rows, [vec![Value::Null]]);
    assert!(matches!(&schema.fields()[0].data_type, LogicalType::Maybe(inner) if matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Timestamp { .. }))));
}

#[tokio::test]
async fn percentile_comparator_rejects_list_and_struct_inputs_even_without_comparisons() {
    for function in ["PERCENTILE_DISC", "PERCENTILE_CONT"] {
        for input in ["ARRAY[n]", "{n:n}"] {
            for source in ["(SELECT 1 AS n WHERE FALSE) t", "(VALUES (1)) t(n)", "(VALUES (1),(2)) t(n)"] {
                for filter in ["", "FILTER (WHERE FALSE)"] {
                    let sql = format!("SELECT {function}(0.5) WITHIN GROUP (ORDER BY {input}) {filter} FROM {source}");
                    assert_eq!(query(&sql, vec![]).await.err().unwrap().code.name, "rtdb.lang/function-type-mismatch", "{sql}");
                }
            }
        }
    }
    assert_eq!(query("SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY ARRAY[_valid_from]) FROM pg_catalog.pg_namespace", vec![]).await.err().unwrap().code.name, "rtdb.lang/function-type-mismatch");
}

#[tokio::test]
async fn percentiles_and_orderings_tell_close_decimals_apart() {
    let source = "(VALUES (CAST(9007199254740993 AS DECIMAL(20,0))), (CAST(9007199254740992 AS DECIMAL(20,0)))) t(n)";
    for (direction, first) in [("ASC", 9_007_199_254_740_992i128), ("DESC", 9_007_199_254_740_993)] {
        let expected = Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(first.to_be_bytes().to_vec(), 20, 0, 128).unwrap());
        assert_eq!(query(&format!("SELECT PERCENTILE_DISC(0) WITHIN GROUP (ORDER BY n {direction}) FROM {source}"), vec![]).await.unwrap().1, [vec![expected.clone()]]);
        assert_eq!(query(&format!("SELECT n FROM {source} ORDER BY n {direction} LIMIT 1"), vec![]).await.unwrap().1, [vec![expected.clone()]]);
        assert_eq!(query(&format!("SELECT n,ROW_NUMBER() OVER (ORDER BY n {direction}) AS r FROM {source} ORDER BY r LIMIT 1"), vec![]).await.unwrap().1, [vec![expected.clone(), Value::I64(1)]]);
    }
    assert_eq!(query("SELECT MIN(n) FROM (VALUES (9007199254740993), (9007199254740992)) t(n)", vec![]).await.unwrap().1, [vec![Value::I64(9_007_199_254_740_992)]]);
}

#[tokio::test]
async fn ordinary_ordering_skips_comparator_for_empty_input_but_rejects_singleton_nested_values() {
    for input in ["ARRAY[n]", "{n:n}"] {
        assert!(query(&format!("SELECT {input} AS v FROM (SELECT 1 AS n WHERE FALSE) t ORDER BY v"), vec![]).await.unwrap().1.is_empty());
        for source in ["(VALUES (1)) t(n)", "(VALUES (1),(2)) t(n)"] {
            assert_eq!(query(&format!("SELECT {input} AS v FROM {source} ORDER BY v"), vec![]).await.err().unwrap().code.name, "rtdb.lang/function-type-mismatch");
        }
    }
    assert_eq!(query("SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY n) FROM (SELECT n FROM (VALUES (1),('x')) t(n) WHERE FALSE) s", vec![]).await.err().unwrap().code.name, "rtdb.lang/function-type-mismatch");
}

#[tokio::test]
async fn nonnumeric_fraction_parameters_fail_before_empty_input_and_filtered_values() {
    for value in [Value::Null, Value::Bool(true), Value::Utf8("0.5".into())] {
        let error = query("SELECT PERCENTILE_CONT($1) WITHIN GROUP (ORDER BY n) FROM (SELECT 1 AS n WHERE FALSE) t", vec![value]).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.query/expected-number");
    }
    assert!(query("SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY CAST(s AS BIGINT)) FILTER (WHERE FALSE) FROM (VALUES ('invalid')) t(s)", vec![]).await.is_err());
}

#[tokio::test]
async fn fractions_outside_the_unit_interval_are_rejected_before_any_row_is_read() {
    for function in ["PERCENTILE_CONT", "PERCENTILE_DISC"] {
        for fraction in [-0.1, 1.1, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            for rows in ["(10),(20)", "(10)"] {
                let error = query(&format!("SELECT {function}($1) WITHIN GROUP (ORDER BY n) FROM (VALUES {rows}) t(n)"), vec![Value::F64(fraction)]).await.unwrap_err();
                assert_eq!(error.code.name, "rtdb.query-operators/percentile-fraction-out-of-range", "{function} {fraction} {rows}");
            }
        }
    }
    let error = query("SELECT PERCENTILE_DISC(2) WITHIN GROUP (ORDER BY n) FROM (VALUES (10),(20)) t(n)", vec![]).await.unwrap_err();
    assert_eq!(error.message.as_deref(), Some("percentile fraction must be between 0 and 1, got: 2.0"));
    assert_eq!(query("SELECT PERCENTILE_CONT(0) WITHIN GROUP (ORDER BY n), PERCENTILE_DISC(1) WITHIN GROUP (ORDER BY n) FROM (VALUES (10),(20)) t(n)", vec![]).await.unwrap().1, [vec![Value::F64(10.0), Value::I64(20)]]);
}

#[test]
fn null_order_warnings_retain_occurrences_and_source_order() {
    let context = context();
    let prepared = prepare("SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY n NULLS LAST), PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n NULLS FIRST), PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY n NULLS LAST) AS test_output_3 FROM (VALUES (1),(2)) t(n)", &context.catalog, &PrepareOptions::default()).unwrap();
    assert_eq!(prepared.notices.iter().map(|notice| notice.message.as_str()).collect::<Vec<_>>(), [
        "NULL ordering is ignored for percentile_disc (nulls are excluded from ordered-set aggregates)",
        "NULL ordering is ignored for percentile_cont (nulls are excluded from ordered-set aggregates)",
        "NULL ordering is ignored for percentile_disc (nulls are excluded from ordered-set aggregates)",
    ]);
}

#[test]
fn ordered_set_syntax_rejects_dynamic_fraction_multiple_keys_and_aggregate_modifiers() {
    let context = context();
    for sql in [
        "SELECT PERCENTILE_CONT(n) WITHIN GROUP (ORDER BY n) FROM (VALUES (1)) t(n)",
        "SELECT PERCENTILE_CONT(0.1+0.2) WITHIN GROUP (ORDER BY n) FROM (VALUES (1)) t(n)",
        "SELECT PERCENTILE_CONT(NULL) WITHIN GROUP (ORDER BY n) FROM (VALUES (1)) t(n)",
        "SELECT PERCENTILE_CONT(DISTINCT 0.5) WITHIN GROUP (ORDER BY n) FROM (VALUES (1)) t(n)",
        "SELECT PERCENTILE_CONT(0.5)",
        "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n,n) FROM (VALUES (1)) t(n)",
        "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n) OVER () FROM (VALUES (1)) t(n)",
        "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY SUM(n)) FROM (VALUES (1)) t(n)",
    ] { assert!(prepare(sql, &context.catalog, &PrepareOptions::default()).is_err(), "{sql}"); }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
