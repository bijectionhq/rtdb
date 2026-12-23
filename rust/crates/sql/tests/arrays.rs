use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use rtdb_value::{error::Result, timestamp::Timestamp, value::Value as V};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(0), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new()).unwrap()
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
async fn an_empty_array_has_no_bounds_and_a_dimension_other_than_one_is_refused() {
    assert_eq!(
        query("SELECT ARRAY_UPPER(ARRAY[1,2],1), ARRAY_UPPER(ARRAY[],1), ARRAY_LOWER(ARRAY[],1), ARRAY_LENGTH(ARRAY[],1), CARDINALITY(ARRAY[])").await.unwrap(),
        [vec![V::I32(2), V::Null, V::Null, V::Null, V::I32(0)]],
    );
    assert_eq!(
        query("SELECT ARRAY_UPPER(v,1), ARRAY_LOWER(v,1), ARRAY_LENGTH(v,1) FROM (VALUES (1, ARRAY[3,4]), (2, TRIM_ARRAY(ARRAY[3],1)), (3, NULL)) AS t(n, v) ORDER BY n").await.unwrap(),
        [vec![V::I32(2), V::I32(1), V::I32(2)], vec![V::Null; 3], vec![V::Null; 3]],
    );
    for sql in ["SELECT ARRAY_UPPER(ARRAY[1],2)", "SELECT ARRAY_LENGTH(ARRAY[1],0)", "SELECT ARRAY_LOWER(ARRAY[],2)"] {
        assert_eq!(query(sql).await.unwrap_err().code.name, "rtdb.lang/array-dimension-error");
    }
    assert!(query("SELECT ARRAY_LENGTH(ARRAY[1],CAST(1 AS INT))").await.is_err());
}

#[tokio::test]
async fn sql_trim_preserves_reference_results() {
    assert_eq!(query("SELECT TRIM_ARRAY(ARRAY[42,43],1)").await.unwrap(), [vec![V::list(vec![V::I64(42)])]]);
    assert_eq!(query("SELECT ARRAY_LENGTH(TRIM_ARRAY(ARRAY[1,2],-1),1),ARRAY_LOWER(TRIM_ARRAY(ARRAY[],-1),1),TRIM_ARRAY(NULL,1),TRIM_ARRAY(ARRAY[1],NULL) AS test_output_4").await.unwrap(),
        [vec![V::I32(3), V::I32(1), V::Null, V::Null]]);
    assert_eq!(query("SELECT TRIM_ARRAY(ARRAY[1,2,3],4)").await.unwrap_err().code.name, "rtdb.lang/array-element-error");
    assert_eq!(query("SELECT TRIM_ARRAY(ARRAY[1,2],CAST(1 AS INT))").await.unwrap(), [vec![V::list(vec![V::I64(1)])]]);
}

#[tokio::test]
async fn array_views_accept_relational_columns_and_keep_casts_deferred() {
    assert_eq!(query("SELECT TRIM_ARRAY(v,1),ARRAY_LENGTH(v,1) FROM (VALUES (ARRAY[1,2]),(ARRAY[3,4,5])) AS t(v)").await.unwrap(),
        [vec![V::list(vec![V::I64(1)]), V::I32(2)], vec![V::list(vec![V::I64(3), V::I64(4)]), V::I32(3)]]);
    assert_eq!(query("SELECT TRIM_ARRAY(CAST(ARRAY['7','bad'] AS BIGINT ARRAY),1)").await.unwrap(), [vec![V::list(vec![V::I64(7)])]]);
    assert_eq!(query("SELECT ARRAY_LENGTH(ARRAY[PG_SLEEP(-0.1)],1)").await.unwrap(), [vec![V::I32(1)]]);
}

#[tokio::test]
async fn sql_trim_count_continuations_preserve_competing_failure_order() {
    for count in ["1/0", "CASE WHEN TRUE THEN 1/0 ELSE 0 END", "COALESCE(NULL,1/0)"] {
        assert_eq!(query(&format!("SELECT TRIM_ARRAY(TRIM_ARRAY(ARRAY[],-2147483648),{count})")).await.unwrap_err().code.name,"rtdb.lang/overflow-error");
    }
    for count in ["CASE WHEN 1/0=0 THEN 0 ELSE 1 END", "CASE WHEN TRUE THEN 1/0 ELSE NULL END", "COALESCE(1/0,0)"] {
        assert_eq!(query(&format!("SELECT TRIM_ARRAY(TRIM_ARRAY(ARRAY[],-2147483648),{count})")).await.unwrap_err().code.name,"rtdb.lang/division-by-zero");
    }
    assert_eq!(query("SELECT TRIM_ARRAY(TRIM_ARRAY(ARRAY[],-2147483648),CASE WHEN TRUE THEN NULL ELSE 1/0 END)").await.unwrap(),[vec![V::Null]]);
}

#[tokio::test]
async fn list_concatenation_is_not_a_matching_concat_clause() {
    let error = query("SELECT [1, 2] || [3]").await.unwrap_err();
    assert_eq!((error.code.name, error.message.as_deref()), ("rtdb.sql/illegal-arg", Some("No matching clause: [<List> <Int(64, true)>]")));
}

#[tokio::test]
async fn cosine_distance_accepts_sql_lists_and_propagates_nulls() {
    let output = query("SELECT COSINE_DISTANCE(ARRAY[1,0], ARRAY[3,0]), COSINE_DISTANCE(ARRAY[1,0], ARRAY[0,3]), COSINE_DISTANCE(ARRAY[1,0], ARRAY[-3,0]), COSINE_DISTANCE(NULL, ARRAY[1])").await.unwrap();
    assert_eq!(output, [vec![V::F64(0.0), V::F64(1.0), V::F64(2.0), V::Null]]);

    let output = query("SELECT COSINE_DISTANCE(ARRAY[1E300,1E300], ARRAY[1E-300,-1E-300])").await.unwrap();
    assert_eq!(output, [vec![V::F64(1.0)]]);
}

#[tokio::test]
async fn cosine_distance_rejects_inputs_without_a_defined_distance() {
    for (arguments, code) in [
        ("ARRAY[1], ARRAY[1,2]", "rtdb.vector/dimensions"),
        ("ARRAY[], ARRAY[]", "rtdb.vector/dimensions"),
        ("ARRAY[1], ARRAY[0]", "rtdb.vector/zero-norm"),
        ("ARRAY[NULL], ARRAY[1]", "rtdb.vector/component"),
        ("ARRAY['vector'], ARRAY[1]", "rtdb.vector/component"),
        ("ARRAY[CAST('Infinity' AS DOUBLE PRECISION)], ARRAY[1]", "rtdb.vector/component"),
        ("1, ARRAY[1]", "rtdb.vector/type"),
        ("ARRAY[1]", "rtdb.sql/sql-error"),
    ] {
        let statement = format!("SELECT COSINE_DISTANCE({arguments})");
        assert_eq!(query(&statement).await.unwrap_err().code.name, code, "{statement}");
    }
}

#[tokio::test]
async fn computed_cosine_has_the_same_score_bits_as_column_pairs() {
    let output = query(
        "SELECT COSINE_DISTANCE(v, ARRAY[x,y]) AS left_score,
                COSINE_DISTANCE(ARRAY[x,y], v) AS right_score,
                COSINE_DISTANCE(v, w) AS column_score
         FROM (VALUES
             (ARRAY[1E290,-8E290], ARRAY[1E-290,2E-290], 1E-290, 2E-290),
             (ARRAY[-5E-200,7E-200], ARRAY[3E195,4E195], 3E195, 4E195)
         ) AS t(v,w,x,y)",
    ).await.unwrap();
    assert_eq!(output.len(), 2);
    for row in output {
        let [V::F64(left), V::F64(right), V::F64(columns)] = row.as_slice() else {
            panic!("Expected three double-precision scores");
        };
        assert_eq!(left.to_bits(), columns.to_bits());
        assert_eq!(right.to_bits(), columns.to_bits());
        assert!((0.0..=2.0).contains(columns));
    }
}

#[tokio::test]
async fn computed_cosine_demands_only_selected_array_elements_and_rows() {
    let output = query(
        "SELECT CASE WHEN enabled THEN COSINE_DISTANCE(TRIM_ARRAY(CAST(v AS BIGINT ARRAY),1), w)
                     ELSE NULL END AS score
         FROM (VALUES
             (1, TRUE, ARRAY['7','bad'], ARRAY[1]),
             (2, FALSE, ARRAY['bad','bad'], ARRAY[0]),
             (3, TRUE, ARRAY['7','bad'], NULL)
         ) AS t(id,enabled,v,w) ORDER BY id",
    ).await.unwrap();
    assert_eq!(output, [vec![V::F64(0.0)], vec![V::Null], vec![V::Null]]);
}

#[tokio::test]
async fn multi_branch_cosine_case_preserves_selected_score_bits_and_nulls() {
    let output = query(
        "SELECT CASE
                    WHEN id = 1 THEN COSINE_DISTANCE(ARRAY[1E290,-8E290], ARRAY[1E-290,2E-290])
                    WHEN 1/(id-1) = 1 THEN COSINE_DISTANCE(ARRAY[1,1/(id-1)], ARRAY[1,1])
                    WHEN id = 3 THEN NULL
                    ELSE COSINE_DISTANCE(ARRAY[-1], ARRAY[1])
                END AS searched_score,
                CASE id
                    WHEN 1 THEN COSINE_DISTANCE(ARRAY[1E290,-8E290], ARRAY[1E-290,2E-290])
                    WHEN 2 THEN COSINE_DISTANCE(ARRAY[1,1], ARRAY[1,1])
                    WHEN 3 THEN NULL
                    ELSE 2E0
                END AS simple_score
         FROM GENERATE_SERIES(1,64) AS t(id) ORDER BY id",
    ).await.unwrap();
    let reference = query("SELECT COSINE_DISTANCE(ARRAY[1E290,-8E290], ARRAY[1E-290,2E-290])").await.unwrap();
    let [V::F64(searched), V::F64(simple)] = output[0].as_slice() else { panic!("Expected two double scores"); };
    let [V::F64(reference)] = reference[0].as_slice() else { panic!("Expected a double score"); };
    assert_eq!(searched.to_bits(), reference.to_bits());
    assert_eq!(simple.to_bits(), reference.to_bits());
    assert_eq!(output[1], [V::F64(0.0), V::F64(0.0)]);
    assert_eq!(output[2], [V::Null, V::Null]);
    assert_eq!(output.len(), 64);
    assert!(output[3..].iter().all(|row| row.as_slice() == [V::F64(2.0), V::F64(2.0)]));
}

#[tokio::test]
async fn multi_branch_cosine_case_reports_the_first_selected_error_in_projection_order() {
    let error = query(
        "SELECT CASE
                    WHEN id = 2 THEN COSINE_DISTANCE(ARRAY[1], ARRAY[1,2])
                    WHEN id = 1 THEN COSINE_DISTANCE(ARRAY[0], ARRAY[1])
                    WHEN 1/(id-1) = 1 THEN COSINE_DISTANCE(ARRAY[1], ARRAY[1])
                    ELSE NULL
                END AS first_score,
                COSINE_DISTANCE(ARRAY[1,1/(id-id)], ARRAY[1,1]) AS second_score
         FROM GENERATE_SERIES(1,64) AS t(id)",
    ).await.unwrap_err();
    assert_eq!(error.code.name, "rtdb.vector/zero-norm");
}

#[tokio::test]
async fn computed_cosine_preserves_element_and_vector_error_precedence() {
    for (arguments, code) in [
        ("v, ARRAY[1,1/n]", "rtdb.lang/division-by-zero"),
        ("ARRAY[1,1/n], v", "rtdb.lang/division-by-zero"),
        ("ARRAY[NULL], ARRAY[1,1/n]", "rtdb.lang/division-by-zero"),
        ("v, ARRAY[NULL,1]", "rtdb.vector/dimensions"),
        ("v, ARRAY[NULL]", "rtdb.vector/zero-norm"),
        ("ARRAY[NULL], v", "rtdb.vector/component"),
    ] {
        let statement = format!("SELECT COSINE_DISTANCE({arguments}) FROM (VALUES (ARRAY[0],0)) AS t(v,n)");
        assert_eq!(query(&statement).await.unwrap_err().code.name, code, "{statement}");
    }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
