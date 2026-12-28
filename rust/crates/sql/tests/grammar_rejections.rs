use rtdb_storage_encoding::ordered::StructFields;
use std::collections::BTreeSet;

use rtdb_plan::*;
use rtdb_sql::{PrepareOptions, prepare_in};
use {
    rtdb_value::error::{Anomaly, AnomalyCategory, Result},
    rtdb_storage_encoding::logical::{LogicalType, ScalarType},
    rtdb_budget::memory::MemoryBudget,
};

struct Fixture;

impl Catalog for Fixture {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        Ok((name.table.schema == "public").then(|| TableBinding::new(name.clone(), Some(16384), StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("a".into(), LogicalType::Scalar(ScalarType::I64)),
        ]))))
    }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

fn rejection(sql: &str) -> Anomaly {
    prepare(sql, &Fixture, &PrepareOptions::default()).unwrap_err()
}

#[test]
fn numbered_parameter_values_are_checked_after_sql_grammar() {
    let memory = MemoryBudget::new(1 << 20);
    let error = rtdb_sql::parse_syntax_in("SELECT $0; SELEC 7", &memory).unwrap_err();
    assert_eq!(error.code.name, "rtdb.sql/sql-error");
    assert!(error.message.as_deref().unwrap().contains("SELEC"));
    for parameter in ["$0", "$99999999999999999999999999"] {
        let source = format!("SELECT {parameter}");
        let syntax = rtdb_sql::parse_syntax_in(&source, &memory).unwrap().into_iter().next().unwrap();
        let error = syntax.resolve(&rtdb_xtql::Xtql).unwrap_err();
        assert_eq!(error.message.as_deref(), Some("SQL parameters use ? or a positive $n index"));
    }
}

#[test]
fn constructs_outside_the_reference_grammar_report_syntax_errors() {
    for sql in [
        "SELECT DISTINCT ON (a) a FROM docs",
        "SELECT CAST(a AS BLOB) FROM docs",
        "SELECT ARRAY_AGG(DISTINCT a) FROM docs",
        "SELECT foo.ROW_NUMBER() OVER (ORDER BY a) FROM docs",
        "EXPLAIN VERBOSE SELECT 1",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    let memory = MemoryBudget::new(64 << 20);
    let error = prepare_in("SELECT TRIM(a, 'x') FROM docs", &rtdb_xtql::Xtql, &Fixture, &PrepareOptions::default(), &memory).unwrap_err();
    assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_cast_target_in_the_second_statement_fails_at_binding_with_its_original_span() {
    let sql = "SELECT 'é';\n  SELECT CAST(a AS BLOB) FROM docs";
    let mut statements = parse(sql).unwrap().into_iter();
    let options = PrepareOptions::default();
    assert!(matches!(statements.next().unwrap().bind(&Fixture, &options).unwrap().statement, Statement::Query(_)));
    let error = statements.next().unwrap().bind(&Fixture, &options).unwrap_err();
    assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"));
    assert_eq!(error.message.as_deref(), Some("Errors parsing SQL statement:\n  - Cast type blob is not part of the XTDB SQL grammar"));
    let start = sql.find("CAST").unwrap();
    let end = sql.find(')').unwrap() + 1;
    assert_eq!(error.context["span"], serde_json::json!({"start": start, "end": end}));
    assert_eq!(error.context["position"], serde_json::json!(start + 1));
    assert!(statements.next().is_none());
}

#[test]
fn direct_script_diagnostics_keep_utf8_byte_coordinates_at_lexing_and_statement_end() {
    let memory = MemoryBudget::new(1 << 20);
    let source = "SELEC 1; SELECT 'é', @";
    let error = rtdb_sql::parse_syntax_in(source, &memory).err().unwrap();
    assert_eq!(error.code.name, "rtdb.sql/sql-error");
    assert_eq!(error.message.as_deref(), Some("Invalid character in SQL source"));
    let start = source.find('@').unwrap();
    assert_eq!(error.context["span"], serde_json::json!({"start": start, "end": start + 1}));
    assert_eq!(error.context["position"], serde_json::json!(start + 1));

    let source = "SELECT 'é';\n SELECT 2 + /* tail */";
    let error = rtdb_sql::parse_syntax_in(source, &memory).err().unwrap();
    assert_eq!(error.code.name, "rtdb.sql/sql-error");
    let end = source.find('+').unwrap() + 1;
    assert_eq!(error.context["span"], serde_json::json!({"start": end, "end": end}));
    assert_eq!(error.context["position"], serde_json::json!(end + 1));
}

#[test]
fn constructs_outside_the_reference_grammar_are_incorrect_sql_errors() {
    for sql in [
        "SELECT a FROM docs LIMIT 1, 2",
        "SELECT a FROM docs FETCH FIRST 10 ROWS WITH TIES",
        "SELECT a FROM docs GROUP BY ROLLUP (a)",
        "SELECT a FROM docs MINUS SELECT a FROM docs",
        "SELECT TOP 1 a FROM docs",
        "SELECT * EXCEPT (a) FROM docs",
        "SELECT ABS(a) OVER (ORDER BY a) FROM docs",
        "SELECT SUM(a) WITHIN GROUP (ORDER BY a) FROM docs",
        "SELECT TRY_CAST(a AS INT) FROM docs",
        "SELECT a FROM docs AS x LEFT SEMI JOIN docs AS y ON TRUE",
        "SELECT * FROM UNNEST([1], [2]) AS t(x)",
        "INSERT INTO docs (_id) VALUES (1) ON CONFLICT DO NOTHING",
        "UPDATE docs SET a = 1 FROM docs AS d2",
        "DELETE FROM docs USING docs AS d2",
        "CREATE VIEW v AS SELECT 1",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
}

#[test]
fn reference_visitor_rejections_stay_unsupported() {
    for (sql, code, message) in [
        ("SELECT ROW_NUMBER() OVER (ORDER BY a ROWS UNBOUNDED PRECEDING) FROM docs", "rtdb.sql/sql-unsupported", "Window frames are unsupported"),
        ("SELECT LEAD(a, 1, 0) OVER (ORDER BY a) FROM docs", "rtdb.sql/lead-lag-default-expr", "LEAD/LAG default expressions are not currently supported"),
        ("WITH RECURSIVE q AS (SELECT 1 AS x) SELECT * FROM q", "rtdb.sql/recursive-ctes", "Recursive CTEs are not supported yet"),
    ] {
        assert_eq!(rejection(sql), Anomaly::from_code(rtdb_value::error::Code::new(code, rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported)), message), "{sql}");
    }
    assert_eq!(rejection("SELECT NTILE(2) OVER (ORDER BY a) FROM docs").category(), AnomalyCategory::Unsupported);
}

#[test]
fn standard_isolation_levels_are_accepted_and_ignored() {
    for sql in ["START TRANSACTION ISOLATION LEVEL SERIALIZABLE", "START TRANSACTION READ ONLY, ISOLATION LEVEL REPEATABLE READ"] {
        let prepared = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap();
        assert!(matches!(prepared.statement, Statement::Control(ref control) if matches!(control.as_ref(), ControlStatement::Begin(_))), "{sql}");
    }
}

#[test]
fn generic_preparation_keeps_control_options_and_parameter_types() {
    let parameter_type = LogicalType::Scalar(ScalarType::Utf8);
    let options = PrepareOptions { parameter_types: [(0, parameter_type.clone())].into(), ..Default::default() };
    let prepared = prepare("BEGIN READ ONLY WITH (TIME ZONE ?, CLOCK_TIME TIMESTAMP '2024-01-01T00:00:00Z')", &Fixture, &options).unwrap();
    assert_eq!(prepared.parameter_types, options.parameter_types);
    let Statement::Control(control) = prepared.statement else { panic!(); };
    let ControlStatement::Begin(options) = *control else { panic!(); };
    assert_eq!(options.timezone, Some(ControlValue::Expression(Expr::Parameter { index: 0, data_type: parameter_type })));
    let Some(ControlAccessOptions::ReadOnly(options)) = options.access else { panic!(); };
    assert_eq!(options.clock_time, Some(ControlValue::TimestampLiteral("2024-01-01T00:00:00Z".into())));
}

#[test]
fn quoted_identifiers_after_a_date_keyword_and_out_of_range_integers_are_sql_errors() {
    let date = rejection(r#"INSERT INTO docs (_id, a) VALUES (1, DATE "2020-01-01")"#);
    assert_eq!((date.category(), date.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"));
    let integer = rejection("INSERT INTO docs (_id, a) VALUES (1, 9223372036854775808)");
    assert_eq!((integer.category(), integer.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"));
    assert!(integer.message.as_deref().unwrap().contains("Cannot parse integer: 9223372036854775808"), "{integer:?}");
}

#[test]
fn reserved_words_name_tables_only_when_quoted() {
    for sql in ["SELECT FROM WHERE", "SELECT * FROM where", "SELECT * FROM docs, order", "INSERT INTO order (_id) VALUES (1)", "DELETE FROM where", "UPDATE where SET a = 1"] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    for sql in [r#"SELECT * FROM "where""#, r#"INSERT INTO "order" (_id) VALUES (1)"#, "SELECT * FROM time", "SELECT * FROM public.docs"] {
        prepare(sql, &Fixture, &PrepareOptions::default()).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[test]
fn hex_quote_literals_are_outside_the_reference_grammar() {
    for sql in ["SELECT X'00'", "INSERT INTO docs (_id, a) VALUES (1, x'DEADBEEF')", "SELECT X'0'"] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    prepare("SELECT X('00')", &Fixture, &PrepareOptions::default()).unwrap();
}

#[test]
fn an_integer_grouping_element_is_an_output_position() {
    prepare("SELECT a, COUNT(*) FROM docs GROUP BY 1", &Fixture, &PrepareOptions::default()).unwrap();
    for (sql, message) in [
        ("SELECT COUNT(*), a FROM docs GROUP BY 3", "GROUP BY position is out of range"),
        ("SELECT a, COUNT(*) FROM docs GROUP BY 0", "SQL column positions start at one"),
        ("SELECT *, a FROM docs GROUP BY 2", "A GROUP BY position cannot count past a wildcard"),
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().is_some_and(|text| text.contains(message)), "{sql}: {error:?}");
    }
    rejection("SELECT COUNT(*), a FROM docs GROUP BY 1");
    assert_eq!(rejection("SELECT absent, COUNT(*) FROM docs GROUP BY 1").code.name, "rtdb.plan/column-not-found");
}

#[test]
fn joins_without_specification_and_global_joins_are_grammar_rejections() {
    for sql in [
        "SELECT * FROM docs JOIN docs AS d2",
        "SELECT * FROM docs INNER JOIN docs AS d2",
        "SELECT * FROM docs LEFT JOIN docs AS d2",
        "SELECT * FROM docs RIGHT JOIN docs AS d2",
        "SELECT * FROM docs FULL OUTER JOIN docs AS d2",
        "SELECT * FROM docs GLOBAL JOIN docs AS d2 ON docs._id = d2._id",
        "SELECT * FROM docs GLOBAL CROSS JOIN docs AS d2",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    prepare("SELECT docs._id FROM docs CROSS JOIN docs AS d2", &Fixture, &PrepareOptions::default()).unwrap();
    prepare("SELECT 1 FROM docs NATURAL JOIN docs AS d2", &Fixture, &PrepareOptions::default()).unwrap();
}

#[test]
fn clickhouse_query_modifiers_cte_without_as_and_bare_from_values_are_rejected() {
    for sql in [
        "SELECT 1 FORMAT JSON",
        "SELECT a FROM docs ORDER BY a WITH FILL STEP 1",
        "SELECT a FROM docs ORDER BY a INTERPOLATE (a AS 1)",
        "SELECT ROW_NUMBER() OVER (ORDER BY a WITH FILL) FROM docs",
        "WITH c (SELECT 1 AS a) SELECT * FROM c",
        "SELECT * FROM VALUES (1, 2) AS t(x, y)",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
    }
    prepare("SELECT * FROM (VALUES (1, 2)) AS t(x, y)", &Fixture, &PrepareOptions::default()).unwrap();
}

#[test]
fn non_grammar_query_bodies_and_table_factors_are_rejected() {
    for sql in [
        "(WITH c AS (SELECT 1 AS a) SELECT * FROM c)",
        "VALUE (1, 2)",
        "RECORDS ({a: 1})",
        "RECORDS COALESCE({a: 1}, {a: 2})",
        "INSERT INTO docs RECORDS ({_id: 1})",
        "SELECT * FROM (SELECT 1 AS a) AS t TABLESAMPLE BERNOULLI (50)",
        "SELECT * FROM (docs JOIN docs AS d2 ON docs._id = d2._id) AS j",
        "SELECT * FROM docs AS d(_id INT, a INT)",
        "SELECT * FROM (SELECT 1) AS t(x INT)",
        "SELECT * FROM UNNEST([1]) AS u(x INT)",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    prepare("RECORDS {a: 1}", &Fixture, &PrepareOptions::default()).unwrap();
    prepare("RECORDS OBJECT(a: 1)", &Fixture, &PrepareOptions::default()).unwrap();
    prepare("INSERT INTO docs RECORDS {_id: 1}", &Fixture, &PrepareOptions::default()).unwrap();
}

#[test]
fn an_aliased_parenthesized_name_resolves_as_an_expression() {
    let error = rejection("SELECT * FROM (docs) AS d");
    assert!(error.message.as_deref().unwrap().contains("docs"), "{error:?}");
    prepare("SELECT * FROM (docs AS d)", &Fixture, &PrepareOptions::default()).unwrap();
    prepare("SELECT * FROM (VALUES (1)) q(n), (q.n) AS t(v)", &Fixture, &PrepareOptions::default()).unwrap();
}

#[test]
fn non_grammar_dml_ddl_and_transaction_forms_are_rejected() {
    for sql in [
        "INSERT docs (_id) VALUES (1)",
        "INSERT docs RECORDS {_id: 1}",
        "INSERT INTO TABLE docs (_id) VALUES (1)",
        "INSERT LOW_PRIORITY INTO docs (_id) VALUES (1)",
        "INSERT INTO docs (_id) PARTITION (p = 1) VALUES (1)",
        "INSERT INTO docs (_id) VALUES (1) AS new_row",
        "PATCH docs RECORDS {_id: 1}",
        "PATCH INTO docs FOR VALID_TIME AS OF TIMESTAMP '2020-01-01T00:00:00Z' RECORDS {_id: 1}",
        "UPDATE OR IGNORE docs SET a = 1",
        "DELETE docs",
        "ERASE docs",
        "UPDATE xtdb.public.docs SET a = 1",
        "DELETE FROM xtdb.public.docs",
        "ERASE FROM xtdb.public.docs",
        "CREATE TABLE docs ()",
        "END",
        "BEGIN WORK",
        "BEGIN TRAN",
        "BEGIN DEFERRED",
        "START TRANSACTION READ ONLY, READ WRITE",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
    }
}

#[test]
fn mutation_columns_require_unqualified_identifiers() {
    for sql in [
        "INSERT INTO docs (_id, where) VALUES (1, 2)",
        "INSERT INTO docs (_id, where) VALUES (1)",
        "INSERT INTO docs (_id, docs.a) VALUES (1, 2)",
        "INSERT INTO docs (_id, where) SELECT _id, a FROM absent",
        "INSERT INTO xtdb.public.docs (_id) VALUES (1)",
        "UPDATE docs SET where = 1",
        "UPDATE docs SET docs.a = 1",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    let options = PrepareOptions::default();
    for sql in [
        "INSERT INTO docs (_id, where) VALUES (1, 2)",
        "INSERT INTO docs (_id, docs.a) VALUES (1, 2)",
    ] {
        assert!(prepare(sql, &Fixture, &options).is_err(), "{sql}");
    }
    for sql in [
        "INSERT INTO docs (_id, \"Where\", DATE) VALUES (1, 2, 3)",
        "UPDATE docs SET \"Where\" = 1, DATE = 2",
    ] {
        assert!(matches!(prepare(sql, &Fixture, &options).unwrap().statement, Statement::Dml(_)), "{sql}");
    }
}

#[test]
fn join_and_projection_names_use_their_identifier_grammar() {
    for sql in [
        "SELECT * FROM (VALUES (1)) AS l(x) JOIN (VALUES (1)) AS r(x) USING (l.x)",
        "SELECT * FROM (VALUES (1)) AS l(\"where\") JOIN (VALUES (1)) AS r(\"where\") USING (where)",
        "SELECT * FROM (VALUES (1)) AS l(where)",
        "SELECT * FROM ABS(1) AS l(x INT)",
        "SELECT * FROM docs AS 't'",
        "SELECT 1 AS 'label'",
        "UPDATE docs AS d(a) SET a = 1",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    let sql = "SELECT \"where\" AS \"label\" FROM (VALUES (1)) AS l(\"where\") JOIN (VALUES (1)) AS r(\"where\") USING (\"where\")";
    let prepared = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap();
    let Statement::Query(query) = prepared.statement else { panic!("query"); };
    assert_eq!(query.schema().fields()[0].name, "label");
}

#[test]
fn malformed_window_arguments_are_grammar_errors() {
    for window in ["LEAD() OVER ()", "LAG(a, ?, 0) OVER ()", "LEAD(a, 1, 0, 0) OVER ()", "ABS(a) OVER w",
        "ROW_NUMBER() OVER (PARTITION BY a + 1)"]
    {
        let sql = format!("SELECT {window} FROM docs");
        let error = rejection(&sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
}

#[test]
fn window_binding_preserves_declaration_callable_and_key_error_order() {
    let call_grammar = "Errors parsing SQL statement:\n  - Window function abs is not part of the XTDB SQL grammar";
    for (sql, code, message) in [
        ("SELECT ABS(1) OVER missing WINDOW w AS (unseen)", "rtdb.sql/sql-error", "Unknown window unseen"),
        ("SELECT ABS(1) OVER missing", "rtdb.sql/sql-error", call_grammar),
        ("SELECT RANK() OVER (ORDER BY missing)", "rtdb.sql/sql-unsupported", "Window function rank"),
        ("SELECT RANK() OVER (ORDER BY missing ROWS UNBOUNDED PRECEDING)", "rtdb.sql/sql-unsupported", "Window frames are unsupported"),
        ("SELECT ROW_NUMBER() OVER (ORDER BY missing)", "rtdb.plan/column-not-found", "Column not found: missing"),
        ("SELECT ROW_NUMBER() OVER (ORDER BY 1)", "rtdb.sql/sql-error", "Window ORDER BY has no output ordinal positions"),
    ] {
        let mut statements = parse(sql).unwrap().into_iter();
        let error = statements.next().unwrap().bind(&Fixture, &PrepareOptions::default()).unwrap_err();
        assert_eq!((error.code.name, error.message.as_deref()), (code, Some(message)), "{sql}");
        if code == "rtdb.plan/column-not-found" {
            let start = sql.find("missing").unwrap();
            assert_eq!(error.context["span"], serde_json::json!({"start": start, "end": start + 7}), "{sql}");
        }
    }
}

#[test]
fn setting_before_explain_and_setting_from_without_to_are_rejected() {
    for sql in [
        "SETTING DEFAULT VALID_TIME ALL EXPLAIN SELECT 1",
        "SETTING CLOCK_TIME = TIMESTAMP '2020-01-01T00:00:00Z' EXPLAIN ANALYZE SELECT 1",
        "SETTING DEFAULT VALID_TIME FROM TIMESTAMP '2020-01-01T00:00:00Z' SELECT * FROM docs",
        "SETTING DEFAULT SYSTEM_TIME FROM TIMESTAMP '2020-01-01T00:00:00Z' SELECT * FROM docs",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
    }
    prepare("EXPLAIN SETTING DEFAULT VALID_TIME ALL SELECT * FROM docs", &Fixture, &PrepareOptions::default()).unwrap();
}

#[test]
fn query_settings_validate_operator_syntax_without_evaluating_the_expression() {
    for expression in ["1 <=> 2", "1 DIV 2", "'x' LIKE ANY ('x')", "TRIM('xy', 'y')", "ARRAY[1,2][1:2]"] {
        let sql = format!("SETTING SNAPSHOT_TIME = ({expression}) SELECT 1");
        assert_eq!(rejection(&sql).code.name, "rtdb.sql/sql-error", "{sql}");
    }
    assert_eq!(rejection("SETTING DEFAULT VALID_TIME AS OF (1 <=> 2) SELECT 1").code.name, "rtdb.sql/sql-error");
    let position = rejection("SETTING SNAPSHOT_TIME = POSITION('x' IN 'xy' USING octets) SELECT 1");
    assert_eq!(position.code.name, "rtdb.sql/illegal-arg");
    assert_eq!(position.message.as_deref(), Some("No matching clause: octets"));
    let prepared = prepare("SETTING SNAPSHOT_TIME = ($2 + 1) SELECT 1", &Fixture, &PrepareOptions::default()).unwrap();
    assert_eq!(prepared.settings.snapshot_time, Some(SettingValue::Unevaluated { parameter_count: 2 }));
}

#[test]
fn non_grammar_string_numeric_and_typed_literals_are_rejected() {
    for sql in [
        "SELECT N'hello'",
        "SELECT U&'\\0041'",
        "SELECT .5",
        "SELECT 1.",
        "SELECT 1L + 2",
        "SELECT INT '1'",
        "SELECT BOOL 'true'",
        "SELECT VARCHAR 'a'",
        "SELECT TIMESTAMP(3) '2020-01-01T00:00:00'",
        "SELECT TIME(3) '12:00:00'",
        "SELECT TIME WITH TIME ZONE '12:00:00Z'",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
    }
    for sql in [
        "SELECT DATE '2020-01-01'",
        "SELECT TIME '12:00:00'",
        "SELECT TIMESTAMP WITH TIME ZONE '2020-01-01T00:00:00Z'",
        "SELECT UUID '00000000-0000-0000-0000-000000000000'",
        "SELECT DURATION 'PT1S'",
        "SELECT KEYWORD 'foo'",
        "SELECT URI 'https://example.com'",
    ] {
        prepare(sql, &Fixture, &PrepareOptions::default()).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[test]
fn non_grammar_cast_data_types_are_rejected() {
    for sql in [
        "SELECT CAST(1 AS INT(10))",
        "SELECT CAST(1 AS BIGINT(20))",
        "SELECT CAST(1 AS SMALLINT(5))",
        "SELECT CAST(1 AS DOUBLE(10))",
        "SELECT CAST(1 AS FLOAT(10, 2))",
        "SELECT CAST('a' AS CHARACTER)",
        "SELECT CAST('a' AS CHARACTER(10))",
        "SELECT CAST('a' AS CHARACTER VARYING(10))",
        "SELECT CAST('a' AS CHAR VARYING(10))",
        "SELECT CAST(X('00') AS BINARY)",
        "SELECT CAST(X('00') AS VARBINARY(16))",
        "SELECT CAST('2020-01-01T00:00:00Z' AS TIMESTAMPTZ(3))",
        "SELECT CAST('a' AS KEYWORD(1))",
        "SELECT CAST(1 AS OID(1))",
        "SELECT CAST([1] AS ARRAY<INT>)",
        "SELECT CAST([1] AS ARRAY(INT))",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    for sql in [
        "SELECT CAST(1 AS FLOAT(24))",
        "SELECT CAST([1] AS INT[])",
        "SELECT CAST([1] AS INT ARRAY)",
        "SELECT CAST('2020-01-01T00:00:00Z' AS TIMESTAMPTZ)",
        "SELECT CAST(DURATION 'PT1S' AS DURATION(6))",
    ] {
        prepare(sql, &Fixture, &PrepareOptions::default()).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[test]
fn non_grammar_function_and_aggregate_forms_are_rejected() {
    for sql in [
        "SELECT ABS('abc' USING OCTETS)",
        "SELECT LENGTH('abc' USING CHARACTERS)",
        "SELECT COALESCE()",
        "SELECT COUNT(ALL *) FROM docs",
        "SELECT SUBSTRING('abc')",
        "SELECT SUBSTRING('abc' FOR 2)",
    ] {
        let error = rejection(sql);
        assert_eq!((error.category(), error.code.name), (AnomalyCategory::Incorrect, "rtdb.sql/sql-error"), "{sql}");
        assert!(error.message.as_deref().unwrap().starts_with("Errors parsing SQL statement:\n  - "), "{sql}");
    }
    prepare("SELECT CHAR_LENGTH('abc' USING OCTETS)", &Fixture, &PrepareOptions::default()).unwrap();
    prepare("SELECT COUNT(ALL a) FROM docs", &Fixture, &PrepareOptions::default()).unwrap();
}

fn parse(sql: &str) -> rtdb_value::error::Result<Vec<rtdb_sql::ParsedStatement<'_>>> {
    rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
