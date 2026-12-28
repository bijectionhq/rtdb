use rtdb_storage_encoding::ordered::StructFields;
use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {rtdb_storage_encoding::{logical::LogicalType, value::Value as V}, rtdb_value::{error::Result, timestamp::Timestamp}};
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
fn text(value: &str) -> V { V::Utf8(value.into()) }

#[test]
fn character_length_forms_select_the_pinned_scalar_and_projection_label() {
    let context = context();
    let options = PrepareOptions::default();
    for spelling in ["CHARACTER_LENGTH", "CHAR_LENGTH"] {
        for (clause, expected) in [
            ("", "character_length"),
            (" USING CHARACTERS", "character_length"),
            (" USING OCTETS", "octet_length"),
        ] {
            let sql = format!("SELECT {spelling}(foo.a{clause}) FROM (VALUES ('é😀')) foo(a)");
            let Statement::Query(relation) = prepare(&sql, &context.catalog, &options).unwrap().statement else {
                panic!("query");
            };
            let expressions = relation.expressions();
            let [rtdb_plan::Expr::Call { dispatch, args, .. }] = expressions.as_slice() else {
                panic!("scalar projection");
            };
            assert_eq!(dispatch.scalar_id().canonical_name(), expected, "{sql}");
            assert!(matches!(args.as_slice(), [rtdb_plan::Expr::Column { .. }]), "{sql}");
            assert_eq!(relation.schema().fields()[0].name, "_column_1", "{sql}");
        }
    }
}

#[tokio::test]
async fn character_length_units_count_unicode_and_preserve_nulls_and_binary_octets() {
    let rows = query("SELECT CHAR_LENGTH('aé😀' USING CHARACTERS), CHARACTER_LENGTH('aé😀' USING OCTETS), \
        CHARACTER_LENGTH(NULL USING CHARACTERS), CHAR_LENGTH(NULL USING OCTETS), CHAR_LENGTH(X('00FF') USING OCTETS), \
        CHAR_LENGTH(CAST(CHARACTER_LENGTH('é😀' USING OCTETS) AS TEXT) USING CHARACTERS)")
        .await.unwrap();
    assert_eq!(rows, [vec![V::I32(3), V::I32(7), V::Null, V::Null, V::I32(2), V::I32(1)]]);
    let error = query("SELECT CHAR_LENGTH(X('00FF') USING CHARACTERS)").await.unwrap_err();
    assert_eq!(error.code.name, "rtdb.lang/function-type-mismatch");
}

#[test]
fn character_length_units_preserve_syntax_and_later_binding_errors() {
    let context = context();
    let options = PrepareOptions::default();
    for spelling in ["CHAR_LENGTH", "CHARACTER_LENGTH"] {
        for wrong_unit in ["BYTES", "\"OCTETS\"", "$1"] {
            let sql = format!("SELECT {spelling}('x' USING {wrong_unit})");
            let error = rtdb_sql::parse_in(&sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err();
            assert_eq!(error.code.name, "rtdb.sql/sql-error");
            assert!(error.message.as_deref().is_some_and(|message| message.contains("CHARACTERS or OCTETS")), "{sql}: {error}");
        }
        for name in [format!("pg_catalog.{spelling}"), format!("\"{spelling}\"")] {
            let sql = format!("SELECT {name}('x')");
            assert!(rtdb_sql::parse_in(&sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok(), "{sql}");
            let error = prepare(&sql, &context.catalog, &options).unwrap_err();
            assert!(error.message.as_deref().is_some_and(|message| message.contains("Unknown function:")), "{sql}: {error}");
            for units in ["CHARACTERS", "OCTETS"] {
                let sql = format!("SELECT {name}('x' USING {units})");
                assert_eq!(rtdb_sql::parse_in(&sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error", "{sql}");
            }
        }
        for argument in ["DISTINCT 'x'", "'x', 'y'", "'x' AS alias", "*"] {
            let sql = format!("SELECT {spelling}({argument} USING OCTETS)");
            assert!(rtdb_sql::parse_in(&sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_err(), "{sql}");
        }
        for null_treatment in ["IGNORE NULLS", "RESPECT NULLS"] {
            for unit in ["CHARACTERS", "OCTETS"] {
                let sql = format!("SELECT {spelling}('x' USING {unit}) {null_treatment}");
                assert!(rtdb_sql::parse_in(&sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_err(), "{sql}");
            }
            let sql = format!("SELECT {spelling}('x') {null_treatment}");
            assert!(prepare(&sql, &context.catalog, &options).is_ok(), "{sql}");
        }
        for unit in ["octets", "Characters"] {
            let sql = format!("SELECT {spelling}('x' USING {unit})");
            assert!(rtdb_sql::parse_in(&sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok(), "{sql}");
            let error = prepare(&sql, &context.catalog, &options).unwrap_err();
            assert_eq!(error.code.name, "rtdb.sql/illegal-arg");
            assert_eq!(error.message, Some(format!("No matching clause: {unit}")));
        }
        let sql = format!("SELECT {spelling}(CHAR_LENGTH('x' USING Characters) USING octets)");
        let error = prepare(&sql, &context.catalog, &options).unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/illegal-arg");
        assert_eq!(error.message.as_deref(), Some("No matching clause: Characters"));
    }
}

#[tokio::test]
async fn sql_concat_stringifies_arguments_and_treats_null_as_empty_text() {
    assert_eq!(query("SELECT CONCAT('a',NULL),CONCAT('a',1) AS test_output_2,CONCAT(1) AS test_output_3,CONCAT(NULL) AS test_output_4,CONCAT(X('0102'),TRUE) AS test_output_5").await.unwrap(),
        [vec![text("a"), text("a1"), text("1"), text(""), text("\\x0102true")]]);
    assert_eq!(query("SELECT 'a'||NULL,X('01')||X('02')").await.unwrap(), [vec![V::Null, V::Binary(vec![1, 2])]]);
    for sql in ["SELECT CONCAT()", "SELECT STR()"] { assert!(prepare(sql, &context().catalog, &PrepareOptions::default()).is_err(), "{sql}"); }
}

#[test]
fn position_preserves_unit_spelling_through_binding() {
    let context = context();
    let options = PrepareOptions::default();
    for units in ["OCTETS", "CHARACTERS"] {
        let sql = format!("SELECT position('a' in 'ba' using {units})");
        prepare(&sql, &context.catalog, &options).unwrap();
    }
    for units in ["octets", "Characters"] {
        let sql = format!("SELECT POSITION('a' IN 'ba' USING {units})");
        assert!(rtdb_sql::parse_in(&sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok(), "{sql}");
        let error = prepare(&sql, &context.catalog, &options).unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/illegal-arg");
        assert_eq!(error.message.as_deref(), Some(format!("No matching clause: {units}").as_str()));
    }
    let sql = "SELECT POSITION('a' IN 'ba' USING \"OCTETS\")";
    assert_eq!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error");
    let nested = "SELECT POSITION(CAST(POSITION('a' IN 'ba' USING Characters) AS TEXT) IN '1' USING octets)";
    let error = prepare(nested, &context.catalog, &options).unwrap_err();
    assert_eq!(error.message.as_deref(), Some("No matching clause: Characters"));
}

#[tokio::test]
async fn stringutil_sql_overlay_position_units_and_binary_functions() {
    assert_eq!(query("SELECT POSITION('é' IN 'a😀éz'),POSITION('é' IN 'a😀éz' USING OCTETS) AS test_output_2,POSITION('é' IN 'a😀éz' USING CHARACTERS) AS test_output_3").await.unwrap(), [vec![V::I32(3), V::I32(6), V::I32(3)]]);
    assert_eq!(query("SELECT OVERLAY('abcdef' PLACING 'zz' FROM 2),OVERLAY('abcdef' PLACING 'zz' FROM 2 FOR 3) AS test_output_2,SUBSTRING(X('010203') FROM 2 FOR 1),TRIM(X('00') FROM X('000100'))").await.unwrap(), [vec![text("azzdef"), text("azzef"), V::Binary(vec![2]), V::Binary(vec![1])]]);
    assert_eq!(query("SELECT OVERLAY('abcdef' PLACING LOWER('ZZ') FROM 2 FOR 1),X('01')||X('02')").await.unwrap(), [vec![text("azzcdef"), V::Binary(vec![1, 2])]]);
}

#[tokio::test]
async fn overlay_and_replace_keep_the_text_that_nothing_names() {
    assert_eq!(query("SELECT OVERLAY('abcdef' PLACING 'X' FROM 4 FOR 0) AS a, OVERLAY('abcdef' PLACING 'X' FROM 4 FOR -2) AS b, OVERLAY('abc' PLACING 'X' FROM 9) AS c, OVERLAY('abc' PLACING 'X' FROM 1 FOR -5) AS d").await.unwrap(),
        [vec![text("abcXdef"), text("abcXbcdef"), text("abcX"), text("Xabc")]]);
    for start in [0, -3] {
        let error = query(&format!("SELECT OVERLAY('abcdef' PLACING 'X' FROM {start} FOR 1)")).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.lang/negative-substring-length", "{start}");
    }
    assert_eq!(query("SELECT REPLACE('abc','','x') AS a, REPLACE('','','x') AS b, REPLACE('abc','b','') AS c, REPLACE('abc','',NULL) AS d").await.unwrap(),
        [vec![text("abc"), text(""), text("ac"), V::Null]]);
}

#[tokio::test]
async fn substring_and_overlay_parse_units_without_changing_character_positions() {
    assert_eq!(query("SELECT SUBSTRING('a😀éz' FROM 2 FOR 2 USING OCTETS) AS sub_octets, SUBSTRING('a😀éz' FROM 2 USING Characters) AS sub_chars").await.unwrap(),
        [vec![text("😀é"), text("😀éz")]]);
    assert_eq!(query("SELECT OVERLAY('a😀éz' PLACING 'Q' FROM 3 FOR 1 USING OCTETS) AS overlay_octets, OVERLAY('a😀éz' PLACING 'Q' FROM 3 USING octets) AS overlay_default").await.unwrap(),
        [vec![text("a😀Qz"), text("a😀Qz")]]);
    assert_eq!(query("SELECT SUBSTRING(NULL FROM 1 USING OCTETS) AS sub_null, SUBSTRING(X('010203') FROM 2 FOR 1 USING CHARACTERS) AS sub_bytes").await.unwrap(),
        [vec![V::Null, V::Binary(vec![2])]]);
}

#[test]
fn substring_and_overlay_units_require_a_complete_standard_operand_list() {
    for sql in [
        "SELECT SUBSTRING('abc' USING CHARACTERS)",
        "SELECT SUBSTRING('abc', 2 USING OCTETS)",
        "SELECT SUBSTR('abc' FROM 2 USING OCTETS)",
        "SELECT SUBSTRING('abc' FROM 2, 1 USING OCTETS)",
        "SELECT SUBSTRING('abc' FROM 2 USING other)",
        r#"SELECT OVERLAY('abc' PLACING 'x' FROM 2 USING "OCTETS")"#,
    ] {
        assert_eq!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error", "{sql}");
    }
    let parsed = rtdb_sql::parse_in(
        "SELECT SUBSTRING(? FROM ? FOR ? USING OCTETS), OVERLAY(? PLACING ? FROM ? FOR ? USING CHARACTERS)",
        &rtdb_xtql::Xtql,
        &rtdb_budget::memory::MemoryBudget::new(1 << 24),
    )
    .unwrap();
    assert_eq!(parsed[0].parameter_count(), 7);
}

#[tokio::test]
async fn substring_bare_length_preserves_start_expression_precedence_and_units() {
    let rows = query("SELECT SUBSTRING('abcdef' FROM 2 3), SUBSTRING('abcdef' FROM 1 + 1 2 * 1), \
        SUBSTRING('abcdef' FROM 2 (1 + 2)), SUBSTRING('abcdef' FROM ABS (2) (1 + 1)), \
        SUBSTRING('abcdef' FROM ABS (2)), SUBSTRING('abcdef' FROM 2 - 1), \
        SUBSTRING('é😀x' FROM 2 1 USING OCTETS)")
        .await.unwrap();
    assert_eq!(
        rows,
        [vec![text("bcd"), text("bc"), text("bcd"), text("bc"), text("bcdef"), text("abcdef"), text("😀")]],
    );
}

#[test]
fn substring_bare_length_requires_a_separate_operand_after_explicit_from() {
    for sql in [
        "SELECT SUBSTRING('abc' FROM 2 1, 3)",
        "SELECT SUBSTRING('abc' FROM 2 1 3)",
        "SELECT SUBSTRING('abc', 2 1)",
        "SELECT SUBSTRING('abc' FROM 2 FROM)",
        "SELECT SUBSTR('abc' FROM 2 1)",
        "SELECT OVERLAY('abc' PLACING 'x' FROM 2 1)",
    ] {
        assert_eq!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error", "{sql}");
    }
    let parametric = "SELECT HISTOGRAM(0.5, 0.6)(x, y)";
    assert_eq!(rtdb_sql::parse_in(parametric, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error");
    for sql in [
        "SELECT SUBSTRING('abc' FROM 2 FOR 1)",
        "SELECT SUBSTRING('abc' FROM 2)",
        "SELECT SUBSTRING('abc', 2, 1)",
        "SELECT SUBSTRING('abc' FROM 2 1)",
    ] {
        assert!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok(), "{sql}");
    }
}

#[test]
fn substring_bare_length_gates_numeric_spelling_before_parsing_the_expression() {
    for length in ["1L", ".1", "1."] {
        let bare = format!("SELECT SUBSTRING('abc' FROM 2 {length})");
        assert_eq!(rtdb_sql::parse_in(&bare, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error", "{bare}");
        let explicit = format!("SELECT SUBSTRING('abc' FROM 2 FOR {length})");
        assert!(rtdb_sql::parse_in(&explicit, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok(), "{explicit}");
    }
}

#[tokio::test]
async fn substring_without_from_preserves_operand_precedence_and_units() {
    let rows = query("SELECT SUBSTRING('abcdef' 2), SUBSTRING('abcdef' 2 FOR 2), \
        SUBSTRING('abcdef' 1 + 1 2 * 1), SUBSTRING(LOWER ('ABCDEF') (2) (1 + 1)), \
        SUBSTRING('abcdef' 2 - 1), \
        SUBSTRING('a😀éz' 2 2 USING octets), SUBSTRING(X('010203') 2 USING CHARACTERS), \
        SUBSTRING(NULL 2 FOR 1)")
        .await.unwrap();
    assert_eq!(
        rows,
        [vec![
            text("bcdef"), text("bc"), text("bc"), text("bc"), text("abcdef"),
            text("😀é"), V::Binary(vec![2, 3]), V::Null,
        ]],
    );
}

#[test]
fn substring_without_from_requires_a_separate_start_and_excludes_commas() {
    for sql in [
        "SELECT SUBSTRING('abc' 2, 1)",
        "SELECT SUBSTRING('abc' 2, 1 USING OCTETS)",
        "SELECT SUBSTRING('abc' 2 FOR 1, 3)",
        "SELECT SUBSTRING('abc' FROM 2, 1)",
        "SELECT SUBSTRING('abc', 2 FOR 1)",
        "SELECT SUBSTRING('abc' 2 1 3)",
        "SELECT SUBSTRING('abc' 1L)",
        "SELECT SUBSTRING('abc' .1)",
        "SELECT SUBSTRING('abc' 1.)",
        "SELECT SUBSTRING('abc' 2 USING other)",
        "SELECT SUBSTR('abc' 2)",
        "SELECT OVERLAY('abc' PLACING 'x' 2)",
    ] {
        assert_eq!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error", "{sql}");
    }
    for sql in [
        "SELECT SUBSTRING('abc')",
        "SELECT SUBSTRING('abc' FOR 2)",
        "SELECT SUBSTRING('abc' 2)",
        "SELECT SUBSTRING('abc' 2 FOR 1)",
        "SELECT SUBSTRING('abc' 2 1)",
    ] {
        assert!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok(), "{sql}");
    }
}

#[tokio::test]
async fn string_null_policy_is_preserved_when_system_table_columns_narrow_at_execution() {
    let context = context();
    let source = "SELECT STR(_valid_from),STRING_TO_ARRAY('ab',CAST(_valid_from AS TEXT)),FORMAT('%s',_valid_from) FROM pg_catalog.pg_namespace LIMIT 1";
    let Statement::Query(relation) = prepare(source, &context.catalog, &PrepareOptions::default()).unwrap().statement else { panic!("query") };
    let mut cursor = PreparedQuery::new(relation).unwrap().execute(context, vec![]).await.unwrap();
    assert!(cursor.runtime_schema().fields().iter().all(|field| field.data_type != LogicalType::Null), "{:?}", cursor.runtime_schema().fields());
    let batch = cursor.next_batch().await.unwrap().unwrap();
    let row = batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), 0).unwrap()).collect::<Vec<_>>();
    assert_eq!(row, [text(""), V::list(vec![text("a"), text("b")]), text("")]);
}

#[tokio::test]
async fn format_writes_the_text_of_an_argument_of_any_type() {
    assert_eq!(query("SELECT FORMAT('%s|%s|%s|%s',42,TRUE,DATE '2024-03-19',CAST(1.50 AS DECIMAL(5,2)))").await.unwrap(), [vec![text("42|true|2024-03-19|1.50")]]);
    assert_eq!(query("SELECT FORMAT('%L %L %L','it''s',42,NULL)").await.unwrap(), [vec![text("'it''s' '42' NULL")]]);
    assert_eq!(query("SELECT FORMAT('%I %s.','a b',NULL)").await.unwrap(), [vec![text("\"a b\" .")]]);
}

/// (Unrun.)
#[tokio::test]
async fn format_refuses_a_template_that_asks_for_more_arguments_than_it_has() {
    for template in ["%s", "%I", "%L"] {
        let refused = query(&format!("SELECT FORMAT('{template} {template}','a')")).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb.lang/invalid-format", "{template}");
    }
    assert_eq!(query("SELECT FORMAT('%s %%','a','b')").await.unwrap(), [vec![text("a %")]]);
}

#[tokio::test]
async fn string_to_array_reads_its_null_string_beside_every_delimiter() {
    let list = |parts: &[Option<&str>]| V::list(parts.iter().map(|part| part.map_or(V::Null, text)).collect());
    assert_eq!(query("SELECT STRING_TO_ARRAY('a,b',',','b'),STRING_TO_ARRAY('ab',NULL,'b') AS characters,STRING_TO_ARRAY('ab','','ab') AS whole").await.unwrap(),
        [vec![list(&[Some("a"), None]), list(&[Some("a"), None]), list(&[None])]]);
    assert!(query("SELECT STRING_TO_ARRAY('a,1',',',1)").await.is_err());
    assert_eq!(query("SELECT STRING_TO_ARRAY('a',',','b','c')").await.unwrap_err().code.name, "rtdb.lang/invalid-function-arity");
}

#[tokio::test]
async fn split_part_takes_a_text_without_a_delimiter_as_one_field() {
    assert_eq!(query("SELECT SPLIT_PART('abc','',1),SPLIT_PART('abc','',-1),SPLIT_PART('abc','',2),SPLIT_PART('a,b,c',',',-1) AS test_output_4").await.unwrap(), [vec![text("abc"), text("abc"), text(""), text("c")]]);
}

#[tokio::test]
async fn regexp_replace_expands_capture_references() {
    assert_eq!(query("SELECT REGEXP_REPLACE('a b a','a','x')").await.unwrap(), [vec![text("x b x")]]);
    assert_eq!(query(r"SELECT REGEXP_REPLACE('ab','(a)(b)','$2$1')").await.unwrap(), [vec![text("ba")]]);
    assert_eq!(query(r"SELECT REGEXP_REPLACE('xx','x','\$1')").await.unwrap(), [vec![text("$1$1")]]);
    assert_eq!(query(r"SELECT REGEXP_REPLACE(NULL,'x','$1')").await.unwrap(), [vec![V::Null]]);
    assert_eq!(
        query(r"SELECT REGEXP_REPLACE('ab','(?<first>a)(b)','\2${first}')").await.unwrap(),
        [vec![text("ba")]]
    );
    assert_eq!(query(r"SELECT REGEXP_REPLACE('yy','x','$2')").await.unwrap(), [vec![text("yy")]]);
    let error = query(r"SELECT REGEXP_REPLACE('xx','x','$2')").await.unwrap_err();
    assert_eq!(error.code.name, "rtdb.regex/invalid-replacement");
}

#[tokio::test]
async fn regclass_and_regproc_text_casts_resolve_captured_catalog_and_search_path() {
    let oid = rtdb_lang::pg_catalog::table_oid(None, &rtdb_storage_encoding::id::TableRef::new("pg_catalog", "pg_class"));
    assert_eq!(query("SELECT CAST('pg_class' AS REGCLASS),CAST(CAST('pg_catalog.pg_class' AS REGCLASS) AS TEXT) AS test_output_2,STR(CAST('pg_class' AS REGCLASS))").await.unwrap(), [vec![V::RegClass(oid), text("pg_class"), text("pg_class")]]);
    assert_eq!(query("SELECT CAST(CAST(42 AS REGCLASS) AS TEXT),CAST(CAST('pg_catalog.array_in' AS REGPROC) AS TEXT) AS test_output_2,CAST(CAST('array_in' AS REGPROC) AS INTEGER) AS test_output_3").await.unwrap(), [vec![text("42"), text("array_in"), V::I32(rtdb_lang::pg_catalog::name_oid("array_in"))]]);
    assert_eq!(query("SELECT CAST('does_not_exist' AS REGCLASS)").await.unwrap_err().code.name, "rtdb.sql/unknown-relation");
    assert_eq!(query("SELECT CAST('does_not_exist' AS REGPROC)").await.unwrap_err().code.name, "rtdb.sql/unknown-proc");
}

#[tokio::test]
async fn position_full_predicate_needles_reach_string_type_admission() {
    for source in ["SELECT POSITION(TRUE=TRUE IN 'x')","SELECT POSITION(TRUE IN (TRUE) IN ('x'))","SELECT POSITION(FALSE OR TRUE IN 'x')"] {
        assert_eq!(query(source).await.unwrap_err().code.name,"rtdb.lang/function-type-mismatch","{source}");
    }
    assert_eq!(query("SELECT POSITION(CASE WHEN TRUE IN (TRUE) THEN 'b' ELSE 'a' END IN ('abc')),POSITION('b' IN CASE WHEN TRUE THEN 'abc' ELSE 'x' END USING OCTETS) AS test_output_2").await.unwrap(),[vec![V::I32(2),V::I32(2)]]);
}

#[test]
fn position_retry_exhaustion_is_a_public_sql_error() {
    let mut source = "'x'".to_owned();
    for _ in 0..16 {
        source = format!("POSITION({source} IN 'x' IN ('x'))");
    }
    let error = rtdb_sql::parse_in(&format!("SELECT {source}"), &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err();
    assert_eq!(error.code.name, "rtdb.sql/sql-error");
    assert!(error.message.as_deref().is_some_and(|message| message.contains("POSITION cumulative parsing work limit exceeded")), "{error:?}");
}

#[test]
fn position_case_haystack_does_not_retry_its_predicates_as_separators() {
    let mut source = "'x'".to_owned();
    for _ in 0..16 {
        source = format!("POSITION(CAST({source} AS VARCHAR) IN CASE WHEN 'x' IN ('x') THEN 'x' ELSE 'x' END)");
    }
    rtdb_sql::parse_in(&format!("SELECT {source}"), &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
}

#[tokio::test]
async fn contiguous_x_paren_quote_is_a_binary_literal_a_spaced_one_is_a_call_and_x_quote_is_rejected() {
    assert_eq!(query("SELECT X('00f0') AS v, x('5C') AS w, X('') AS e").await.unwrap(), [vec![V::Binary(vec![0x00, 0xf0]), V::Binary(vec![0x5c]), V::Binary(vec![])]]);
    let odd = query("SELECT X('0') AS v").await.unwrap_err();
    assert_eq!(odd.message.as_deref(), Some("Cannot parse binary string expr: X('0') - failed with message Odd number of characters."));
    for call in ["SELECT X ('00') AS v", "SELECT X('GG') AS v", "SELECT \"X\"('00') AS v"] {
        assert!(query(call).await.unwrap_err().message.unwrap().starts_with("Unknown function: "), "{call}");
    }
    for quoted in ["SELECT X'00f0' AS v", "SELECT x'5C' AS w", "SELECT X'0' AS v", "SELECT X'' AS e"] {
        let error = query(quoted).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/sql-error", "{quoted}");
        assert!(error.message.unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{quoted}");
    }
}

#[tokio::test]
async fn struct_literal_keys_named_like_odbc_escapes_stay_struct_keys() {
    let rows = query("SELECT {d: 1} AS a, [{t: 1, v: 2}] AS b, {ts: TIMESTAMP '2020-01-01Z'} AS c").await.unwrap();
    let [a, b, c] = rows[0].as_slice() else { panic!("{rows:?}") };
    assert_eq!(a, &V::Struct(StructFields::from([("d".into(), V::I64(1))])));
    assert_eq!(b, &V::list(vec![V::Struct(StructFields::from([("t".into(), V::I64(1)), ("v".into(), V::I64(2))]))]));
    assert!(matches!(c, V::Struct(fields) if matches!(fields.get("ts"), Some(V::Timestamp { .. }))), "{c:?}");
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

#[tokio::test]
async fn a_trim_without_characters_strips_spaces_and_no_other_white_space() {
    let padded = "E' \\t a \\n '";
    for (call, expected) in [("LTRIM", "\t a \n "), ("RTRIM", " \t a \n"), ("BTRIM", "\t a \n"), ("TRIM", "\t a \n")] {
        assert_eq!(query(&format!("SELECT {call}({padded})")).await.unwrap(), [vec![text(expected)]], "{call}");
    }
    assert_eq!(query("SELECT LTRIM(NULL), RTRIM('  '), BTRIM('xax', 'x')").await.unwrap(), [vec![V::Null, text(""), text("a")]]);
}

/// (Unrun.)
#[tokio::test]
async fn parse_ident_reads_identifiers_and_its_flag_ends_the_name_before_other_text() {
    let names = |names: &[&str]| [vec![V::list(names.iter().map(|name| text(name)).collect())]];
    for (call, expected) in [
        ("PARSE_IDENT('S . \"T.x\"')", names(&["s", "T.x"])),
        ("PARSE_IDENT('s.f(1)', FALSE)", names(&["s", "f"])),
        ("PARSE_IDENT('a b', FALSE)", names(&["a"])),
    ] {
        assert_eq!(query(&format!("SELECT {call}")).await.unwrap(), expected, "{call}");
    }
    for refused in ["PARSE_IDENT('foo()')", "PARSE_IDENT('a b', TRUE)", "PARSE_IDENT('1a')", "PARSE_IDENT('\"\"')", "PARSE_IDENT('a.\"\"', FALSE)"] {
        assert!(query(&format!("SELECT {refused}")).await.is_err(), "{refused}");
    }
}
