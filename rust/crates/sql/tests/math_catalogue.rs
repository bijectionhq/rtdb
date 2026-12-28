use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::value::Value as V};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap()
}
async fn query(source: &str) -> Result<Vec<Vec<V>>> {
    let context = context();
    let Statement::Query(relation) = prepare(source, &context.catalog, &PrepareOptions::default())?.statement else { panic!("query") };
    let mut cursor = PreparedQuery::new(relation)?.execute(context, vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() { rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?); }
    }
    Ok(rows)
}
#[tokio::test]
async fn nullable_integer_products_keep_the_result_width_after_widening() {
    let rows = query("SELECT x*x*-x*x*x/x + y AS product, x*y*x*y*-x/-x AS mixed
                      FROM (VALUES (99::INTEGER, 97::INTEGER), (NULL::INTEGER, 15::INTEGER)) AS t(x,y)
                      ORDER BY product NULLS LAST").await.unwrap();
    assert_eq!(rows, [vec![V::I32(-96_059_504), V::I32(92_217_609)], vec![V::Null, V::Null]]);
}

#[tokio::test]
async fn integer_products_can_widen_before_division() {
    let rows = query("SELECT x*x*x*x*x/x AS product FROM (VALUES (99::INTEGER), (47::INTEGER), (10::INTEGER)) AS t(x)").await.unwrap();
    assert_eq!(rows, [vec![V::I32(96_059_601)], vec![V::I32(4_879_681)], vec![V::I32(10_000)]]);
    let overflow = query("SELECT x*x*x*x*x AS product FROM (VALUES (99::INTEGER)) AS t(x)").await.unwrap_err();
    assert_eq!(overflow.code.name, "rtdb.lang/overflow-error");
}

#[tokio::test]
async fn sql_registered_math_calls_reach_the_numeric_core() {
    assert_eq!(query("SELECT LOG10(100),SINH(0),COSH(0),TANH(0),MOD(-5,3),MOD(5,-3) AS test_output_6").await.unwrap(),
        [vec![V::F64(2.0),V::F64(0.0),V::F64(1.0),V::F64(0.0),V::I64(-2),V::I64(2)]]);
    assert_eq!(query("SELECT LOG10(NULL),COSH(NULL),MOD(1,NULL)").await.unwrap(), [vec![V::Null,V::Null,V::Null]]);
    assert_eq!(query("SELECT FLOOR(1.9),CEIL(-1.9),CEILING(1.2)").await.unwrap(), [vec![V::F64(1.0),V::F64(-1.0),V::F64(2.0)]]);
    assert_eq!(query("SELECT ROUND(1.0e300,10),ROUND(5.0,308),ROUND(2.345,2) AS test_output_3").await.unwrap(), [vec![V::F64(1.0e300),V::F64(5.0),V::F64(2.35)]]);
    for (value, scale, rounded) in [
        (308264.19860823173, 10, 308264.1986082317), (308264.19860823173, 11, 308264.19860823173), (285649.57848, 10, 285649.57848),
        (-7.885968290963921, 16, -7.885968290963921), (97231726842801.34, 1, 97231726842801.3), (1.0e-310, 320, 1.0e-310),
        (1.234e-30, 32, 1.23e-30), (1.7e308, -309, 0.0),
    ] {
        assert_eq!(query(&format!("SELECT ROUND(CAST('{value:e}' AS DOUBLE PRECISION),{scale})")).await.unwrap(), [vec![V::F64(rounded)]], "{value:e} at {scale}");
    }
    for (value, whole) in [("2.5", 2.0), ("3.5", 4.0), ("-2.5", -2.0), ("0.5", 0.0), ("2.6", 3.0), ("Infinity", f64::INFINITY)] {
        assert_eq!(query(&format!("SELECT ROUND('{value}'::DOUBLE)")).await.unwrap(), [vec![V::F64(whole)]], "{value}");
    }
    assert_eq!(query("SELECT ROUND(v) AS whole, ROUND(v, 0) AS zero, ROUND(v, n) AS places FROM (VALUES (2.5, 0), (4.5, NULL), ('Infinity'::DOUBLE, NULL), ('Infinity'::DOUBLE, -400)) AS t(v, n)").await.unwrap(), [
        vec![V::F64(2.0), V::F64(3.0), V::F64(3.0)], vec![V::F64(4.0), V::F64(5.0), V::Null],
        vec![V::F64(f64::INFINITY), V::F64(f64::INFINITY), V::Null], vec![V::F64(f64::INFINITY); 3],
    ]);
    assert_eq!(query("SELECT ROUND('Infinity'::DOUBLE, NULL), ROUND('2.5'::DECIMAL(3, 1)) = 3").await.unwrap(), [vec![V::Null, V::Bool(true)]]);
    assert_eq!(query("SELECT MOD(1,0)").await.unwrap_err().code.name, "rtdb.lang/division-by-zero");
    // The remainder keeps the dividend's sign: SQL's MOD, the remainder of the quotient truncated toward zero.
    assert_eq!(query("SELECT MOD(-5.5,3.0) AS negative, MOD(5.5,-3.0) AS positive").await.unwrap(),
        [vec![V::F64(-2.5),V::F64(2.5)]]);
    assert_eq!(query("SELECT -7 / 2, -7 % 2, 7 / -2, 7 % -2").await.unwrap(),
        [vec![V::I64(-3),V::I64(-1),V::I64(-3),V::I64(1)]]);
    assert!(query("SELECT SINH('invalid')").await.is_err());
}

#[tokio::test]
async fn sql_math_refuses_an_argument_outside_the_domain_and_a_result_outside_the_range() {
    for refused in [
        "SQRT(-1)", "SQRT('-Infinity'::DOUBLE)", "LN(0)", "LN(-1)", "LOG10(0)", "LOG10(-1)", "LOG(10,0)", "LOG(10,-1)", "LOG(0,5)",
        "LOG(1,5)", "LOG(1,1)", "POWER(0,-1)", "POWER(0,'-Infinity'::DOUBLE)", "POWER(-1,0.5)", "POWER(10,400)", "POWER(10,-400)",
        "EXP(1000)", "EXP(-1000)", "ASIN(1.1)", "ACOS(-1.1)", "SIN('Infinity'::DOUBLE)", "COS('-Infinity'::DOUBLE)", "TAN('Infinity'::DOUBLE)",
    ] {
        assert_eq!(query(&format!("SELECT {refused}")).await.unwrap_err().code.name, "rtdb.lang/overflow-error", "{refused}");
        let column = format!("SELECT CASE WHEN v = 1 THEN {refused} ELSE v END FROM (VALUES (2.0), (NULL)) AS t(v)");
        assert_eq!(query(&column).await.unwrap(), [vec![V::F64(2.0)], vec![V::Null]], "{column}");
    }
    for (kept, value) in [
        ("SQRT('Infinity'::DOUBLE)", f64::INFINITY), ("EXP('Infinity'::DOUBLE)", f64::INFINITY), ("EXP('-Infinity'::DOUBLE)", 0.0),
        ("LN('Infinity'::DOUBLE)", f64::INFINITY), ("LN(1)", 0.0), ("LOG(10,1)", 0.0), ("SQRT(0)", 0.0), ("EXP(0)", 1.0),
        ("POWER(0,0)", 1.0), ("POWER(0,2)", 0.0), ("POWER(-2,3)", -8.0), ("POWER(0.5,'Infinity'::DOUBLE)", 0.0), ("SIN(0)", 0.0),
    ] {
        assert_eq!(query(&format!("SELECT {kept}")).await.unwrap(), [vec![V::F64(value)]], "{kept}");
    }
    let rows = query("SELECT SQRT('NaN'::DOUBLE), LN('NaN'::DOUBLE), POWER('NaN'::DOUBLE,2)").await.unwrap();
    assert!(rows[0].iter().all(|value| matches!(value, V::F64(value) if value.is_nan())), "{rows:?}");
    assert_eq!(query("SELECT SQRT(NULL),POWER(NULL,-1),LOG(NULL,0)").await.unwrap(), [vec![V::Null, V::Null, V::Null]]);
}

#[test]
fn sql_mod_discards_payloads_at_either_null_argument_and_preserves_selection_demands() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let monotonic = std::sync::Arc::clone(det.effects().monotonic());
    det.block_on(async move {
        let start = monotonic.now();
        for expression in ["MOD(NULL,1 / 0)", "MOD(1 / 0,NULL)", "MOD(PG_SLEEP(60.0),1 / 0)", "MOD(1 / 0,PG_SLEEP(60.0))"] {
            assert_eq!(query(&format!("SELECT {expression}")).await.unwrap(), [vec![V::Null]], "{expression}");
        }
        assert_eq!(monotonic.now(), start);
        for expression in ["MOD(CASE WHEN 1 / 0 = 0 THEN 1 ELSE 2 END,NULL)", "MOD(CASE WHEN TRUE THEN 1 / 0 ELSE NULL END,NULL)"] {
            assert_eq!(query(&format!("SELECT {expression}")).await.unwrap_err().code.name, "rtdb.lang/division-by-zero", "{expression}");
        }
    });
}

#[tokio::test]
async fn sql_numeric_admission_uses_the_sql_registry_before_shared_expression_normalization() {
    assert_eq!(query(r#"SELECT "log10"(100),custom.LOG10(100),"Custom"."sinh"(0),"mod"(-5,3)"#).await.unwrap(),
        [vec![V::F64(2.0),V::F64(2.0),V::F64(0.0),V::I64(-2)]]);
    for expression in [
        r#""LOG10"(100)"#, r#"custom."SINH"(0)"#, r#""double"(7)"#, "custom.double(7)",
        "RANDOM()", "SLEEP(NULL)", "TRUNC(1)", "ATAN2(1,1)", "DEGREES(1)", "RADIANS(1)",
        "LOG(10)", "LEAST()", "GREATEST()",
    ] {
        assert!(query(&format!("SELECT {expression}")).await.is_err(), "{expression}");
        assert!(query(&format!("SETTING SNAPSHOT_TIME={expression} SELECT 1")).await.is_err(), "{expression}");
    }
}

#[test]
fn scalar_arity_comes_from_the_same_signature_in_queries_and_settings() {
    let context = context();
    let options = PrepareOptions::default();
    for sql in ["SELECT LOG(10)", "SETTING SNAPSHOT_TIME=LOG(10) SELECT 1"] {
        let error = prepare(sql, &context.catalog, &options).err().unwrap();
        assert_eq!(error.code.name, "rtdb.lang/invalid-function-arity", "{sql}");
    }
    for sql in ["SELECT LOG(10, 100)", "SETTING SNAPSHOT_TIME=LOG(10, 100) SELECT 1"] {
        assert!(prepare(sql, &context.catalog, &options).is_ok(), "{sql}");
    }
    for sql in [
        "SELECT SEARCH_SCORE('doc', 'query', 1, 2)",
        "SELECT SEARCH_SCORE('doc', 'query', 1, 2, ARRAY[1])",
        "SELECT SEARCH_SCORE('doc', 'query', 1, 2, ARRAY[1], 'simple')",
    ] {
        let error = prepare(sql, &context.catalog, &options).err().unwrap();
        assert_eq!(error.code.name, "rtdb.lang/invalid-function-arity", "{sql}");
    }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
