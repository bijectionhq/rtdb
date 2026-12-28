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
async fn regex_predicates_lower_flags_negation_and_common_value_operands() {
    for (expression,expected) in [
        ("'A' LIKE_REGEX 'a' FLAG 'i'",true),("'A' NOT LIKE_REGEX 'a'",true),
        ("'A' ~ 'a'",false),("'A' ~* 'a'",true),("'A' !~ 'a'",true),("'A' !~* 'a'",false),
        ("'A' || 'b' LIKE_REGEX 'a' || 'b' FLAG 'i'",true),
        ("NOT 'A' ~* 'a' OR 'A' ~* 'a' AND TRUE",true),
        ("'a' LIKE_REGEX 'a' = TRUE",true),
        ("'A' LIKE_REGEX 'a' FLAG CASE WHEN TRUE THEN 'i' ELSE '' END",false),
        ("('a' LIKE_REGEX 'a' FLAG '') IN (TRUE,FALSE)",true),
    ] { assert_eq!(query(&format!("SELECT {expression}"),vec![]).await.unwrap(),[vec![V::Bool(expected)]],"{expression}"); }
    assert_eq!(query("SELECT $1 LIKE_REGEX $2 FLAG $3",vec![V::Utf8("A".into()),V::Utf8("a".into()),V::Utf8("i".into())]).await.unwrap(),[vec![V::Bool(false)]]);
    assert_eq!(query("SELECT $1 ~* $2",vec![V::Utf8("A".into()),V::Utf8("a".into())]).await.unwrap(),[vec![V::Bool(true)]]);
    assert_eq!(query("SELECT SUM(v) = 1 AND 'a' LIKE_REGEX MAX(p) FROM (VALUES (1,'a')) AS t(v,p)",vec![]).await.unwrap(),[vec![V::Bool(true)]]);
}

#[tokio::test]
async fn regex_sql_demand_preserves_control_selection_and_literal_flags() {
    assert_eq!(query("SELECT CAST(1 / 0 AS TEXT) LIKE_REGEX '['",vec![]).await.unwrap_err().code.name,"rtdb.regex/invalid-pattern");
    for expression in ["NULL LIKE_REGEX '['","CAST(1 / 0 AS TEXT) LIKE_REGEX '[' FLAG NULL"] {
        assert_eq!(query(&format!("SELECT {expression}"),vec![]).await.unwrap(),[vec![V::Null]]);
    }
    assert_eq!(query("SELECT 'A' LIKE_REGEX 'a' FLAG CAST(1 / 0 AS TEXT)",vec![]).await.unwrap(),[vec![V::Bool(false)]]);
    assert_eq!(query("SELECT 'A' LIKE_REGEX '[' FLAG CASE WHEN 1 / 0 = 0 THEN 'i' ELSE '' END",vec![]).await.unwrap_err().code.name,"rtdb.lang/division-by-zero");
    assert_eq!(query("SELECT 'A' LIKE_REGEX 'a' FLAG CASE WHEN TRUE THEN CAST(1 / 0 AS TEXT) ELSE NULL END",vec![]).await.unwrap_err().code.name,"rtdb.lang/division-by-zero");
    for source in ["SELECT LIKE_REGEX('a','a','')","SELECT 'a' LIKE_REGEX 'a' FLAG 1","SELECT 1 ~ 'a'"] { assert!(query(source,vec![]).await.is_err(),"{source}"); }
}

#[test]
fn regex_settings_preserve_flags_parameters_without_materializing_the_private_pair() {
    let source = "SETTING CLOCK_TIME = ? LIKE_REGEX ? FLAG ? SELECT ?";
    assert_eq!(rtdb_sql::parse_in(source, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap()[0].parameter_count(),4);
    let prepared = prepare(source,&context().catalog,&PrepareOptions::default()).unwrap();
    assert_eq!(prepared.parameter_types.len(),4);
    assert_eq!(prepared.settings.clock_time.unwrap().parameter_count(),3);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

#[tokio::test]
async fn regex_matches_unicode_scalars_and_rejects_java_pattern_syntax() {
    let source = "SELECT REGEXP_REPLACE('😀','','x'), '😀' LIKE_REGEX '^.$' AS is_one, 'é' ~ '^\\w$' AS unicode_word";
    assert_eq!(
        query(source, vec![]).await.unwrap(),
        [vec![V::Utf8("x😀x".into()), V::Bool(true), V::Bool(true)]]
    );

    for (pattern, code) in [
        (r"(?<=.)b", "rtdb.regex/unsupported-construct"),
        (r"(a)\1", "rtdb.regex/unsupported-construct"),
        (r"\p{javaLowerCase}", "rtdb.regex/invalid-pattern"),
        (r"\uDE00", "rtdb.regex/invalid-pattern"),
        (r"\G", "rtdb.regex/invalid-pattern"),
    ] {
        let source = format!("SELECT '😀b' LIKE_REGEX '{pattern}'");
        assert_eq!(query(&source, vec![]).await.unwrap_err().code.name, code, "{pattern}");
        let source = format!("SELECT REGEXP_REPLACE('😀b','{pattern}','x')");
        assert_eq!(query(&source, vec![]).await.unwrap_err().code.name, code, "{pattern}");
    }
}
