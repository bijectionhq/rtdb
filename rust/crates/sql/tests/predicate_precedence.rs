use std::{collections::BTreeMap,sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot,DatabaseSnapshot,PreparedQuery,QueryContext,QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::value::Value as V};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    QueryContext::new(catalog,MemoryBudget::new(1 << 27),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions::default(),&CancellationToken::new()).unwrap()
}
async fn query(source: &str,arguments: Vec<V>) -> Result<Vec<Vec<V>>> {
    let context = context();
    let result = async {
        let Statement::Query(relation) = prepare(source,&context.catalog,&PrepareOptions::default())?.statement else { panic!() };
        let mut cursor = PreparedQuery::new(relation)?.execute(Arc::clone(&context),arguments).await?;
        let mut rows = vec![];
        while let Some(batch) = cursor.next_batch().await? {
            for row in 0..batch.as_record_batch().num_rows() { rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field,array)|read_value(field,array.as_ref(),row)).collect::<Result<_>>()?); }
        }
        Ok(rows)
    }.await;
    assert_eq!(context.memory.used_bytes(),0);
    result
}

#[tokio::test]
async fn ordinary_predicates_bind_above_comparison_and_below_common_values() {
    for (expression,expected) in [
        ("FALSE = 'a' LIKE 'a'",false),("TRUE = 'a' ILIKE 'A'",true),
        ("TRUE = 1 IN (1)",true),("FALSE = 1 NOT IN (1)",true),
        ("TRUE = 1 BETWEEN 0 AND 2",true),("FALSE = 1 NOT BETWEEN 0 AND 2",true),
        ("'a' LIKE 'a' = TRUE",true),("'a' || 'b' ILIKE 'A' || 'B'",true),
        ("NOT FALSE = 'a' LIKE 'a' AND TRUE",true),
        ("1 BETWEEN 0 AND 2 IN (TRUE)",true),("'a' LIKE 'a' IN (TRUE)",true),
        ("TRUE = 1 IN (SELECT 1)",true),("TRUE = 1 IN (0,1,2,3,4,5,6,7,8)",true),
        ("1 + 2 & 3 BETWEEN 2 | 1 AND 4 - 1",true),
    ] { assert_eq!(query(&format!("SELECT {expression}"),vec![]).await.unwrap(),[vec![V::Bool(expected)]],"{expression}"); }
    assert_eq!(query("SELECT NULL LIKE 'a' OR FALSE,NOT 1 BETWEEN 0 AND 2",vec![]).await.unwrap(),[vec![V::Null,V::Bool(false)]]);
}

#[test]
fn escape_values_are_syntax_only_and_never_bind_or_execute() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let monotonic = std::sync::Arc::clone(det.effects().monotonic());
    det.block_on(async move {
        let start = monotonic.now();
        for escape in ["1 / 0","PG_SLEEP(0.005)","unknown_column","UNREGISTERED_FUNCTION()","(SELECT missing FROM missing_table)","(NOT TRUE)","CASE WHEN 1 / 0 = 0 THEN 1 ELSE 2 END"] {
            assert_eq!(query(&format!("SELECT 'a' LIKE 'a' ESCAPE {escape}"),vec![]).await.unwrap(),[vec![V::Bool(true)]],"{escape}");
        }
        assert_eq!(monotonic.now(),start);
        let source = "SELECT 'a' LIKE 'a' ESCAPE ?,?";
        assert_eq!(rtdb_sql::parse_in(source, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap()[0].parameter_count(),2);
        let prepared = prepare(source,&context().catalog,&PrepareOptions::default()).unwrap();
        assert_eq!(prepared.parameter_types.keys().copied().collect::<Vec<_>>(),[1]);
    });
}

#[test]
fn common_value_operands_require_parentheses_around_predicates_and_boolean_operators() {
    for source in [
        "SELECT 'a' LIKE NOT TRUE","SELECT 'a' ILIKE NOT TRUE","SELECT 'a' LIKE 'a' ESCAPE NOT TRUE",
        "SELECT 'a' LIKE_REGEX NOT TRUE","SELECT 'a' LIKE_REGEX 'a' FLAG NOT TRUE","SELECT 'a' ~ NOT TRUE",
        "SELECT 1 BETWEEN NOT TRUE AND 2","SELECT 1 BETWEEN 0 AND NOT TRUE",
        "SELECT 1 BETWEEN 0 AND 2 BETWEEN FALSE AND TRUE","SELECT 'a' LIKE 'a' BETWEEN FALSE AND TRUE",
        "SELECT 'a' LIKE - NOT TRUE","SELECT 'a' LIKE 'a' ESCAPE 1 + NOT TRUE",
    ] { assert!(rtdb_sql::parse_in(source, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_err(),"{source}"); }
    for source in [
        "SELECT 'a' LIKE (NOT TRUE)","SELECT 'a' LIKE (TRUE = TRUE)","SELECT 'a' LIKE_REGEX 'a' FLAG (NOT TRUE)",
        "SELECT 1 BETWEEN (NOT TRUE) AND 2","SELECT (1 BETWEEN 0 AND 2) BETWEEN FALSE AND TRUE",
        "SELECT 'a' LIKE 'a' ESCAPE CAST(NOT TRUE AS TEXT)","SELECT 'a' LIKE 'a' ESCAPE POSITION((TRUE = TRUE) IN 'x')",
    ] { assert!(rtdb_sql::parse_in(source, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok(),"{source}"); }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

#[tokio::test]
async fn a_false_operand_wins_over_a_failure_in_every_order() {
    let rows = "(VALUES (0, 0), (1, 1), (0, 1), (2, 0)) AS t(a, b)";
    // Each division fails in a row in which the other one, or the comparison, is false.
    let (first, second, third) = ("1 / a > 0", "a <> 0", "1 / (a - 2) < 0");
    for [x, y, z] in [[first, second, third], [first, third, second], [second, first, third], [second, third, first], [third, first, second], [third, second, first]] {
        for predicate in [format!("{x} AND {y} AND {z}"), format!("{x} AND ({y} AND {z})"), format!("({x} AND {y} AND {z}) IS TRUE")] {
            let sql = format!("SELECT a, b FROM {rows} WHERE {predicate}");
            assert_eq!(query(&sql, vec![]).await.unwrap(), [vec![V::I64(1), V::I64(1)]], "{sql}");
        }
    }
    for predicate in ["1 / a > 0 OR a = 0", "a = 0 OR 1 / a > 0"] {
        let sql = format!("SELECT COUNT(*) FROM {rows} WHERE {predicate}");
        assert_eq!(query(&sql, vec![]).await.unwrap(), [vec![V::I64(3)]], "{sql}");
    }
    // Nothing excuses the row 0 here.
    for predicate in ["1 / a > 0 AND b < 2", "b < 2 AND 1 / a > 0", "1 / a > 0 AND 1 / b > 0", "1 / a > 0 OR b > 1"] {
        let error = query(&format!("SELECT a FROM {rows} WHERE {predicate}"), vec![]).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.lang/division-by-zero", "{predicate}");
    }
    // A WHERE and an IS TRUE ask only whether it is true, so an unknown conjunct excuses a failure. The value of an AND does not.
    for predicate in ["1 / a > 0 AND 1 / (b - 1) > NULL", "1 / (b - 1) > NULL AND 1 / a > 0"] {
        let sql = |select: &str| format!("SELECT {select} FROM (VALUES (0, 0)) AS t(a, b)");
        assert!(query(&format!("{} WHERE {predicate}", sql("a")), vec![]).await.unwrap().is_empty(), "{predicate}");
        assert_eq!(query(&sql(&format!("({predicate}) IS TRUE")), vec![]).await.unwrap(), [vec![V::Bool(false)]], "{predicate}");
        assert_eq!(query(&sql(predicate), vec![]).await.unwrap_err().code.name, "rtdb.lang/division-by-zero", "{predicate}");
    }
    // The correlated conjunct is false for the row that fails, so the subquery that runs as a join does not fail either.
    let sql = "SELECT l.k FROM (VALUES (1)) AS l(k) WHERE EXISTS (SELECT 1 FROM (VALUES (1, 1), (9, 0)) AS r(k, b) WHERE 1 / r.b > 0 AND r.k = l.k)";
    assert_eq!(query(sql, vec![]).await.unwrap(), [vec![V::I64(1)]]);
}
