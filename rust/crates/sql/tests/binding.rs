use rtdb_value::error::public;
use rtdb_storage_encoding::ordered::StructFields;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_plan::*;
use rtdb_sql::{PrepareOptions};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, id::TableRef, value::Value}, rtdb_value::error::Result};

struct Fixture;

#[test]
fn nested_cte_sees_the_outer_definition_and_restores_it_for_siblings() {
    let input = query("WITH MATERIALIZED q AS (SELECT 1 AS v),
        r AS (WITH MATERIALIZED q AS (SELECT v FROM q) SELECT v FROM q)
        SELECT r.v AS a, q.v AS b FROM r CROSS JOIN q");
    let RelationNode::Let { binding: outer, body } = input.node() else { panic!("Expected an outer binding"); };
    let inner = body.nodes().into_iter().find_map(|node| match node.node() {
        RelationNode::Let { binding, .. } => Some(binding),
        _ => None,
    }).unwrap();
    assert!(!std::sync::Arc::ptr_eq(outer, inner));
    let references = body.nodes().into_iter().filter_map(|node| match node.node() {
        RelationNode::Reference { binding } => Some(binding),
        _ => None,
    }).collect::<Vec<_>>();
    assert_eq!(references.len(), 3);
    assert!(std::sync::Arc::ptr_eq(references[0], outer));
    assert!(std::sync::Arc::ptr_eq(references[1], inner));
    assert!(std::sync::Arc::ptr_eq(references[2], outer));
}

#[test]
fn period_diagnostics_use_the_cte_name_even_when_referenced_through_an_alias() {
    for with in ["WITH", "WITH MATERIALIZED"] {
        for period in ["SYSTEM_TIME", "VALID_TIME"] {
            let sql = format!("{with} q AS (SELECT 1 AS v) SELECT other.v FROM q FOR {period} ALL AS other");
            let error = prepare(&sql, &Fixture, &PrepareOptions::default()).unwrap_err();
            assert_eq!(error.code.name, "rtdb.sql/sql-error", "{sql}");
            assert_eq!(error.message.as_deref(), Some("Errors planning SQL statement:\n  - Period specifications not allowed on CTE reference: q"), "{sql}");
            assert_eq!(error.context["errors"][0]["table-name"], serde_json::Value::String("q".into()), "{sql}");
        }
    }
}

#[test]
fn table_periods_have_no_local_or_outer_column_scope() {
    for (source, column) in [
        ("SELECT * FROM absent.docs FOR SYSTEM_TIME AS OF foo", "foo"),
        ("SELECT * FROM foo FOR VALID_TIME BETWEEN source.region AND other", "region"),
        ("SELECT * FROM (VALUES (CURRENT_TIMESTAMP)) q(at_time), LATERAL (SELECT * FROM foo FOR SYSTEM_TIME AS OF q.at_time) t", "at_time"),
        ("SELECT * FROM foo FOR VALID_TIME AS OF CASE WHEN 1 IN (2, bad) THEN CURRENT_TIMESTAMP ELSE CURRENT_TIMESTAMP END", "bad"),
    ] {
        let error = prepare(source, &Fixture, &PrepareOptions::default()).unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/no-column-refs-allowed", "{source}");
        assert_eq!(error.message.as_deref(), Some(format!("No column reference allowed in table period specification: {column}").as_str()), "{source}");
    }
    assert!(prepare("SELECT * FROM foo FOR SYSTEM_TIME AS OF CURRENT_TIMESTAMP", &Fixture, &PrepareOptions::default()).is_ok());
}

/// (Unrun.) Each partition and the write itself would evaluate such a bound for itself.
#[test]
fn a_bound_of_a_time_period_calls_no_volatile_function() {
    let bound = "CASE WHEN GEN_RANDOM_UUID() IS NULL THEN CURRENT_TIMESTAMP ELSE CURRENT_TIMESTAMP END";
    for source in [
        format!("SELECT * FROM foo FOR VALID_TIME AS OF {bound}"),
        format!("SELECT * FROM foo FOR SYSTEM_TIME BETWEEN CURRENT_TIMESTAMP AND {bound}"),
        format!("DELETE FROM foo FOR PORTION OF VALID_TIME FROM {bound} TO DATE '2030-01-01'"),
        format!("PATCH INTO foo FOR PORTION OF VALID_TIME FROM {bound} TO DATE '2030-01-01' RECORDS {{_id: 1}}"),
    ] {
        let error = prepare(&source, &Fixture, &PrepareOptions::default()).unwrap_err();
        assert!(error.message.as_deref().is_some_and(|message| message.contains("cannot call a volatile function")), "{source}: {error:?}");
    }
}

#[test]
fn insert_values_without_a_projection_reports_both_planning_diagnostics() {
    let sql = "INSERT INTO foo VALUES (1, unresolved_function())";
    let error = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(error.code.name, "rtdb.sql/sql-error");
    assert_eq!(error.message.as_deref(), Some("Errors planning SQL statement:\n  - INSERT with VALUES needs column name list\n  - INSERT does not contain mandatory _id column"));
    assert_eq!(error.context["errors"], serde_json::json!([{}, {}]));
    let select = prepare("INSERT INTO foo SELECT 1 AS v", &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(select.context["errors"], serde_json::json!([{}]));
    assert_eq!(select.message.as_deref(), Some("Errors planning SQL statement:\n  - INSERT does not contain mandatory _id column"));
}

#[test]
fn invalid_values_projection_remains_available_for_resolution() {
    for source in [
        "INSERT INTO foo (_id, v) VALUES (1)",
        "INSERT INTO foo (_id, v) VALUES (unbound_name)",
        "INSERT INTO foo (_id, v) VALUES (1, 2), (3)",
    ] {
        let error = prepare(source, &Fixture, &PrepareOptions::default()).unwrap_err();
        assert_eq!(error.context["errors"], serde_json::json!([{"expected": 2, "given": 1}]), "{source}");
    }
    let source = "INSERT INTO foo (_id, v) VALUES (1), (2,3,4), (5,6)";
    let error = prepare(source, &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(error.context["errors"], serde_json::json!([
        {"expected": 2, "given": 1},
        {"expected": 2, "given": 3},
    ]));
}

#[test]
fn values_join_each_column_independently_and_sort_by_its_original_position() {
    let input = query("VALUES (1, NULL, 1, NULL), (2, NULL, 1, 'x'), (3, NULL, 'y', 'z') ORDER BY 4, 1");
    let integer = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let fields = input.schema().fields();
    assert_eq!(fields[0].data_type, integer);
    assert_eq!(fields[1].data_type, LogicalType::Null);
    assert_eq!(fields[2].data_type, LogicalType::join_all([&integer, &text]));
    assert_eq!(fields[3].data_type, text.maybe());
    let RelationNode::Sort { order_by, .. } = input.node() else { panic!("Expected an ordered VALUES table"); };
    assert_eq!(order_by[0].expr, fields[3].expression());
    assert_eq!(order_by[1].expr, fields[0].expression());
}

#[test]
fn values_rows_share_the_unit_without_sharing_a_subquery_attachment() {
    let input = query("VALUES (1), ((SELECT 2)), (3)");
    let RelationNode::Rename { input, .. } = input.node() else { panic!("Expected VALUES"); };
    let RelationNode::Set { left, right: last, .. } = input.node() else { panic!("Expected the last row"); };
    let RelationNode::Set { left: first, right: middle, .. } = left.node() else { panic!("Expected two rows"); };
    let RelationNode::Project { input: first, .. } = first.node() else { panic!("Expected the first projection"); };
    let RelationNode::Project { input: middle, .. } = middle.node() else { panic!("Expected the middle projection"); };
    let RelationNode::Project { input: last, .. } = last.node() else { panic!("Expected the last projection"); };
    assert!(std::sync::Arc::ptr_eq(first, last));
    assert!(first.schema().is_empty());
    assert_eq!(middle.schema().len(), 1);
}

#[test]
fn table_projection_failures_report_dependent_columns_in_order() {
    let sql = "INSERT INTO foo (_id) SELECT _id FROM UNNEST([1,2,3]) x (_id, foo)";
    let error = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(error.code.name, "rtdb.sql/sql-error");
    assert_eq!(error.message.as_deref(), Some(
        "Errors planning SQL statement:\n  - Table projection mismatch for x (_id,foo)\n  - Column not found: _id",
    ));
    assert_eq!(error.context["errors"], serde_json::json!([
        {"table-alias": "x", "projections": ["_id", "foo"]},
        {"chain": ["_id"]},
    ]));

    let qualified = prepare("SELECT x._id FROM UNNEST([1,2,3]) x (_id, foo)", &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(qualified.context["errors"][1]["chain"], serde_json::json!(["_id", "x"]));

    let sql = "INSERT INTO foo (_id) FROM generate_series (1,4) xs (x, foo)";
    let error = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(error.message.as_deref(), Some(concat!(
        "Errors planning SQL statement:\n  - Table projection mismatch for xs (x,foo)",
        "\n  - Column count mismatch: expected 1, given 0",
        "\n  - INSERT does not contain mandatory _id column",
    )));
    assert_eq!(error.context["errors"], serde_json::json!([
        {"table-alias": "xs", "projections": ["x", "foo"]},
        {"expected": 1, "given": 0},
        {},
    ]));
}

#[test]
fn invalid_interval_default_reports_its_source_occurrence_once() {
    let error = prepare("SETTING DEFAULT VALID_TIME AS OF INTERVAL 'bad' SELECT * FROM foo",&Fixture,&PrepareOptions::default()).unwrap_err();
    assert_eq!(error.message.as_deref(),Some("Errors planning SQL statement:\n  - Cannot parse interval: bad - failed with message null"));
    assert_eq!(serde_json::to_value(&error.context).unwrap(),serde_json::json!({"errors":[{"i-str":"bad","msg":null}]}));
}

#[test]
fn update_interval_diagnostics_admit_assignments_before_the_predicate() {
    let error = prepare("UPDATE foo SET v=INTERVAL 'set-bad' WHERE INTERVAL 'where-bad' IS NULL",&Fixture,&PrepareOptions::default()).unwrap_err();
    assert_eq!(error.message.as_deref(),Some("Errors planning SQL statement:\n  - Cannot parse interval: set-bad - failed with message null\n  - Cannot parse interval: where-bad - failed with message null"));
    assert_eq!(serde_json::to_value(&error.context).unwrap(),serde_json::json!({"errors":[{"i-str":"set-bad","msg":null},{"i-str":"where-bad","msg":null}]}));
}

#[test]
fn table_interval_diagnostics_admit_valid_time_before_system_time() {
    let error = prepare("SELECT 1 FROM foo FOR SYSTEM_TIME AS OF INTERVAL 'system-bad' FOR VALID_TIME AS OF INTERVAL 'valid-bad'",&Fixture,&PrepareOptions::default()).unwrap_err();
    assert_eq!(error.message.as_deref(),Some("Errors planning SQL statement:\n  - Cannot parse interval: valid-bad - failed with message null\n  - Cannot parse interval: system-bad - failed with message null"));
    assert_eq!(serde_json::to_value(&error.context).unwrap(),serde_json::json!({"errors":[{"i-str":"valid-bad","msg":null},{"i-str":"system-bad","msg":null}]}));
}

#[test]
fn parsed_parameter_count_precedes_dml_table_binding() {
    let parsed = parse("UPDATE absent SET value = $3 WHERE _id = ?").unwrap();
    assert_eq!(parsed[0].kind(), rtdb_sql::StatementKind::Dml);
    assert_eq!(parsed[0].parameter_count(), 3);
    assert_eq!(parse("SELECT '?' AS literal, $2").unwrap()[0].parameter_count(), 2);
}

#[test]
fn temporal_projection_resolves_hidden_columns_without_expanding_wildcards() {
    assert_eq!(query("SELECT * FROM foo").schema().len(), 4);
    assert_eq!(query("SELECT _valid_from, _valid_to, _system_from, _system_to FROM foo FOR ALL SYSTEM_TIME").schema().len(), 4);
    assert_eq!(query("SELECT f._iid, f._valid_from, (SELECT f._system_from) AS captured FROM foo AS f(a,b,c,d)").schema().len(), 3);
    assert_eq!(query("SELECT f.* FROM foo AS f(a,b,c,d) WHERE f._valid_from<=CURRENT_TIMESTAMP").schema().len(), 4);
    assert_eq!(query("SELECT f.* FROM foo AS f(a, b, c, d)").schema().len(), 4);
    assert_eq!(query("SELECT * FROM UNNEST($1) AS items(value)").schema().len(), 1);
}

#[test]
fn wildcards_keep_visible_periods_and_system_aliases_in_first_occurrence_order() {
    let input = query("SELECT f.*, f._system_time AS p FROM foo AS f(region, _valid_time, region, _iid, price)");
    assert_eq!(
        input.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(),
        ["region", "_valid_time", "_iid", "price", "p"],
    );
    let columns = &find_scan(&input).columns;
    assert_eq!(columns.iter().filter(|field| field.name == "_iid").count(), 1);
    for endpoint in ["_valid_from", "_valid_to", "_system_from", "_system_to"] {
        assert!(columns.iter().any(|field| field.name == endpoint));
    }
    assert!(!columns.iter().any(|field| matches!(field.name.as_str(), "_valid_time" | "_system_time")));
}

#[test]
fn insert_records_selects_named_fields_in_column_list_order() {
    let sql = r#"INSERT INTO foo ("Where", _id, absent) RECORDS
        {_id: 1, "Where": 2, discarded: 1 / 0}, {_id: 3, discarded: 4}"#;
    let options = PrepareOptions::default();
    let Statement::Dml(Dml::Insert { input, .. }) = prepare(sql, &Fixture, &options).unwrap().statement else {
        panic!("Expected an INSERT");
    };
    let fields = input.schema().fields();
    assert_eq!(fields.iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["Where", "_id", "absent"]);
    assert_eq!(fields[2].data_type, LogicalType::Null);
    let RelationNode::Values { rows } = input.node() else { panic!("Expected record rows"); };
    assert_eq!(rows.as_slice(), [
        vec![Expr::Literal(Value::I64(2)), Expr::Literal(Value::I64(1)), Expr::Literal(Value::Null)],
        vec![Expr::Literal(Value::Null), Expr::Literal(Value::I64(3)), Expr::Literal(Value::Null)],
    ]);

    let parameters = PrepareOptions { parameter_types: BTreeMap::from([(0, LogicalType::Struct(StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("discarded".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ])))]), ..options };
    let Statement::Dml(Dml::Insert { input, .. }) = prepare("INSERT INTO foo (_id) RECORDS ?", &Fixture, &parameters).unwrap().statement else {
        panic!("Expected an INSERT");
    };
    assert_eq!(input.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["_id"]);
    assert_eq!(input.parameter_count(), 1);
}

#[test]
fn literal_records_keep_first_seen_order_and_patch_field_presence() {
    let sql = "PATCH INTO foo RECORDS {_id: 1, price: NULL}, {region: 'eu', _id: 2}";
    let Statement::Dml(Dml::Patch { input, records, .. }) = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement else {
        panic!("Expected a PATCH");
    };
    assert_eq!(input.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["_id", "price", "region"]);
    assert_eq!(records, [
        RecordFields::Literal(BTreeSet::from(["_id".into(), "price".into()])),
        RecordFields::Literal(BTreeSet::from(["_id".into(), "region".into()])),
    ]);
    let RelationNode::Values { rows } = input.node() else { panic!("Expected record rows"); };
    assert_eq!(rows.as_slice(), [
        vec![Expr::Literal(Value::I64(1)), Expr::Literal(Value::Null), Expr::Literal(Value::Null)],
        vec![Expr::Literal(Value::I64(2)), Expr::Literal(Value::Null), Expr::Literal(Value::Utf8("eu".into()))],
    ]);
}

#[test]
fn computed_records_keep_whole_record_evaluation_and_parameter_binding() {
    for cell in ["$1", "1 / 0"] {
        let input = query(&format!("RECORDS {{a: 1, b: 2}}, {{b: {cell}, a: 3}}"));
        let RelationNode::Values { rows } = input.node() else { panic!("Expected record rows"); };
        assert_eq!(rows.len(), 2);
        assert_eq!(input.parameter_count(), usize::from(cell == "$1"));
        for row in rows {
            assert_eq!(row.len(), 2);
            assert!(row.iter().all(|field| matches!(field, Expr::Field { expr, .. } if matches!(expr.as_ref(), Expr::Struct(_)))));
        }
    }
}

#[test]
fn insert_records_uses_reference_column_grammar_and_keeps_nested_sources() {
    let options = PrepareOptions::default();
    for sql in [
        "INSERT INTO foo (_id, where) RECORDS {_id: 1}",
        "INSERT INTO foo (foo._id) RECORDS {_id: 1}",
        "PATCH INTO foo (_id) RECORDS {_id: 1}",
    ] {
        assert_eq!(prepare(sql, &Fixture, &options).unwrap_err().code.name, "rtdb.sql/sql-error", "{sql}");
    }
    let sql = "INSERT INTO foo (_id) SELECT r._id FROM (RECORDS {_id: 1}) AS r";
    assert!(matches!(prepare(sql, &Fixture, &options).unwrap().statement, Statement::Dml(Dml::Insert { .. })));
}

#[test]
fn table_declarations_bind_as_ddl() {
    for sql in ["CREATE TABLE empty_table", "CREATE OR ALTER TABLE empty_table (_id, v)"] {
        assert!(matches!(prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement, Statement::Ddl(_)));
    }
}

#[test]
fn role_edits_are_unsupported_before_any_statement_in_the_batch_can_bind() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    for statement in ["GRANT reader TO alice", "REVOKE reader FROM alice"] {
        for sql in [
            statement.to_owned(),
            format!("EXPLAIN {statement}"),
            format!("PREPARE edit_roles AS {statement}"),
            format!("INSERT INTO docs (_id) VALUES (1); {statement}"),
        ] {
            let error = rtdb_sql::parse_statement_batch(&sql, &memory).err().expect(&sql);
            assert_eq!(error.code, rtdb_sql::errors::SQL_UNSUPPORTED, "{sql}");
        }
        let error = prepare(statement, &Fixture, &PrepareOptions::default()).unwrap_err();
        assert_eq!(error.code, rtdb_sql::errors::SQL_UNSUPPORTED);
    }
}

#[test]
fn create_and_alter_table_refuse_the_erasure_attachment_column() {

    let options = PrepareOptions::default();
    for sql in [
        "CREATE TABLE docs (_UNITS VARBINARY)",
        r#"CREATE TABLE docs ("_units" TEXT)"#,
        r#"CREATE OR ALTER TABLE docs (_id, "_units")"#,
    ] {
        let error = prepare(sql, &Fixture, &options).unwrap_err();
        assert_eq!(error.code.detail, Some(public::RESERVED_COLUMN), "{sql}");
        assert_eq!(error.context.get("column").and_then(|value| value.as_str()), Some("_units"));
    }
    assert!(matches!(prepare("CREATE TABLE docs (_id, units)", &Fixture, &options).unwrap().statement, Statement::Ddl(_)));
}

#[test]
fn a_primary_key_declaration_names_the_key_every_row_has() {
    let statement = prepare("CREATE TABLE docs (_id BIGINT PRIMARY KEY, email TEXT)", &Fixture, &PrepareOptions::default()).unwrap().statement;
    assert!(matches!(statement, Statement::Ddl(rtdb_plan::Ddl::CreateTable { .. })));
}

#[test]
fn typed_declarations_bind_native_columns_and_allow_untyped_neighbors() {
    let sql = r#"CREATE TABLE docs (_id TEXT, "ExactName" BIGINT, effective TIMESTAMPTZ, tags TEXT[], dynamic)"#;
    let statement = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement;
    let Statement::Ddl(rtdb_plan::Ddl::CreateTable { columns, .. }) = statement else {
        panic!("Expected a table declaration");
    };
    use rtdb_storage_encoding::logical::TimeUnit;
    assert_eq!(columns, vec![
        ("_id".into(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
        ("ExactName".into(), LogicalType::Scalar(ScalarType::I64).maybe()),
        ("effective".into(), LogicalType::Scalar(ScalarType::Timestamp { timezone: Some("UTC".into()), unit: TimeUnit::Microsecond }).maybe()),
        ("tags".into(), LogicalType::list(LogicalType::Scalar(ScalarType::Utf8)).maybe()),
        ("dynamic".into(), LogicalType::Nothing),
    ]);
    for sql in [
        "CREATE TABLE docs (v BIGINT, V TEXT)",
        "CREATE TABLE docs (_valid_from TIMESTAMPTZ)",
        "CREATE TABLE docs (v TEXT NOT NULL)",
        "CREATE TABLE docs (_id BIGINT, email TEXT PRIMARY KEY)",
        "CREATE TABLE docs (_id BIGINT PRIMARY KEY, email TEXT PRIMARY KEY)",
        "CREATE TABLE docs (v imaginary_type)",
    ] {
        assert!(prepare(sql, &Fixture, &PrepareOptions::default()).is_err(), "{sql}");
    }
}

#[test]
fn primary_keys_keep_declaration_order_and_reject_ambiguous_names() {
    let sql = "CREATE TABLE orders (item BIGINT, tenant TEXT, PRIMARY KEY (tenant, item))";
    let Statement::Ddl(rtdb_plan::Ddl::CreateTable { primary_key, .. }) =
        prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement else { panic!("table") };
    assert_eq!(primary_key, ["tenant", "item"]);
    for key in ["tenant, tenant", "unknown", "item, unknown"] {
        let sql = format!("CREATE TABLE orders (item BIGINT, tenant TEXT, PRIMARY KEY ({key}))");
        assert!(prepare(&sql, &Fixture, &PrepareOptions::default()).is_err());
    }
}

#[test]
fn derived_keys_supply_identity_and_determine_placement() {
    let sql = "CREATE TABLE orders (item BIGINT NOT NULL, tenant TEXT, PRIMARY KEY (tenant, item)) PARTITION BY (tenant)";
    let Statement::Ddl(rtdb_plan::Ddl::CreateTable { primary_key, columns, .. }) =
        prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement else { panic!("table") };
    assert_eq!(primary_key, ["tenant", "item"]);
    assert_eq!(columns.last(), Some(&("_id".into(), LogicalType::Scalar(ScalarType::Utf8))));
    for sql in [
        "CREATE TABLE orders (item BIGINT, tenant TEXT, PRIMARY KEY (item)) PARTITION BY (tenant)",
        "CREATE TABLE orders (item BIGINT, tenant TEXT, PRIMARY KEY (item, tenant)) PARTITION BY (tenant)",
        "CREATE TABLE orders (item BIGINT NULL, PRIMARY KEY (item))",
        "CREATE TABLE orders (_id TEXT, item BIGINT, PRIMARY KEY (item))",
    ] {
        assert!(prepare(sql, &Fixture, &PrepareOptions::default()).is_err(), "{sql}");
    }
}

#[test]
fn create_table_places_a_table_by_a_column_or_in_a_locality_group() {
    use rtdb_storage_encoding::id::PlacementClass;
    let placement = |sql: &str| {
        let Statement::Ddl(rtdb_plan::Ddl::CreateTable { placement, .. }) = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement
        else { panic!("Expected a table declaration: {sql}") };
        placement
    };
    assert_eq!(placement("CREATE TABLE orders (_id, customer TEXT)"), PlacementClass::Home, "a table without PARTITION BY stays at home");
    assert_eq!(placement("CREATE TABLE orders (_id, customer TEXT) PARTITION BY (customer)"), PlacementClass::PartitionBy { column: "customer".into() });
    assert_eq!(placement("CREATE TABLE events (_place TEXT, seq BIGINT, PRIMARY KEY (_place, seq)) PARTITION BY (_place)"),
        PlacementClass::PartitionBy { column: "_place".into() });
    assert_eq!(placement("CREATE TABLE orders PARTITION BY (_id)"), PlacementClass::PartitionBy { column: "_id".into() });
    assert_eq!(placement("create or alter table orders (_id, Customer) partition by (Customer) in group Regions"),
        PlacementClass::Group { name: "regions".into(), column: "customer".into() });
    assert_eq!(placement(r#"CREATE TABLE orders PARTITION BY ("Customer") IN GROUP "EU""#),
        PlacementClass::Group { name: "EU".into(), column: "Customer".into() });
    for sql in [
        "CREATE TABLE orders PLACE (customer)",
        "CREATE TABLE orders PARTITION BY customer",
        "CREATE TABLE orders PARTITION BY (customer, region)",
        "CREATE TABLE orders PARTITION BY (customer) IN regions",
        "CREATE TABLE orders PARTITION BY (customer) GROUP regions",
        "CREATE TABLE orders PARTITION BY (customer) IN GROUP",
        "CREATE TABLE orders PARTITION BY (_valid_from)",
        "CREATE TABLE orders PARTITION BY (customer) extra",
    ] {
        assert!(prepare(sql, &Fixture, &PrepareOptions::default()).is_err(), "{sql}");
    }
}

impl Catalog for Fixture {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into(), "archive".into()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        Ok((name.table.schema == "public").then(|| TableBinding::new(name.clone(), Some(if name.database == "xtdb" { 16384 } else { 20000 }), StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("region".into(), LogicalType::Scalar(ScalarType::Utf8)),
            ("price".into(), LogicalType::Scalar(ScalarType::I64)),
            ("ExactName".into(), LogicalType::Scalar(ScalarType::Bool)),
        ]))))
    }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

fn query(sql: &str) -> std::sync::Arc<Relation> {
    let Statement::Query(query) = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement else { panic!("Expected query") };
    query
}

fn parameters(relation: &Relation) -> Vec<usize> {
    let mut parameters = Vec::new();
    for expression in relation.expressions() { expression.visit(&mut |expr| { if let Expr::Parameter { index, .. } = expr { parameters.push(*index); } }); }
    for child in relation.children() { parameters.extend(self::parameters(child)); }
    parameters
}

fn find_scan(relation: &Relation) -> &Scan {
    if let RelationNode::Scan(scan) = relation.node() { return scan; }
    find_scan(relation.children()[0])
}

#[test]
fn anonymous_params_bound_in_lexical_order_5988() {
    let projected = query("SELECT ? AS p1, ? AS p2, region FROM docs WHERE region = ?");
    assert_eq!(parameters(&projected), [0, 1, 2]);
    let grouped = query("SELECT ? AS p1, ? AS p2 FROM docs GROUP BY region HAVING region > ?");
    assert_eq!(parameters(&grouped), [0, 1, 2]);
    let nested = query("SELECT ? AS p1, s.x FROM (SELECT ? AS x FROM docs) s");
    assert_eq!(parameters(&nested), [0, 1]);
    let expression = query("SELECT ? || ? AS p1 FROM docs WHERE region = ?");
    assert_eq!(parameters(&expression), [0, 1, 2]);
}

#[test]
fn from_where_param_order_bug_4305() {
    let relation = query("SELECT _id FROM foo FOR VALID_TIME AS OF ? WHERE _id = ?");
    assert!(matches!(&find_scan(&relation).valid_time, TemporalFilter::At(at) if matches!(at.as_ref(), Expr::Parameter { index: 0, .. })));
    assert_eq!(parameters(&relation), [1, 0]);
}

#[test]
fn dynamic_temporal_filters_3068_bind_each_dimension() {
    for (sql, expected) in [
        ("SELECT price FROM foo FOR VALID_TIME FROM ? TO ?", "from-to"),
        ("SELECT price FROM foo FOR VALID_TIME BETWEEN ? AND ?", "between"),
    ] {
        let relation = query(sql);
        let filter = &find_scan(&relation).valid_time;
        match (expected, filter) {
            ("from-to", TemporalFilter::FromTo { from, to })
                if matches!(from.as_ref(), Expr::Parameter { index: 0, .. })
                    && matches!(to.as_ref(), Expr::Parameter { index: 1, .. }) => {}
            ("between", TemporalFilter::Between { from, to })
                if matches!(from.as_ref(), Expr::Parameter { index: 0, .. })
                    && matches!(to.as_ref(), Expr::Parameter { index: 1, .. }) => {}
            _ => panic!("Temporal parameter identity changed"),
        }
    }
    let relation = query("SELECT price FROM foo FOR ALL SYSTEM_TIME FOR VALID_TIME ONLY FROM ? TO ?");
    let scan = find_scan(&relation);
    assert_eq!(scan.system_time, TemporalFilter::All);
    assert!(scan.clamp_valid_time);
}

#[test]
fn insert_plan_keeps_column_names_and_lexical_parameters() {
    let prepared = prepare("INSERT INTO users (_id, region, price) VALUES (?, ?, ?)", &Fixture, &PrepareOptions::default()).unwrap();
    let Statement::Dml(Dml::Insert { table, input, .. }) = prepared.statement else { panic!("Expected insert") };
    assert_eq!(table.table, TableRef::new("public", "users"));
    assert_eq!(input.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["_id", "region", "price"]);
    assert_eq!(parameters(&input), [0, 1, 2]);
}

#[test]
fn temporal_dml_targets_keep_aliases_and_extent() {
    let prepared = prepare("UPDATE users FOR PORTION OF VALID_TIME FROM DATE '2021-07-01' AS u SET region = 'eu' WHERE u._id = ?", &Fixture, &PrepareOptions::default()).unwrap();
    let Statement::Dml(Dml::Update { input, valid_time, assignments, .. }) = prepared.statement else { panic!("Expected update") };
    assert!(matches!(valid_time, TemporalFilter::FromTo { .. }));
    assert_eq!(assignments[0], ("region".into(), Expr::Literal(Value::Utf8("eu".into()))));
    assert_eq!(parameters(&input), [0]);
    assert!(matches!(prepare("ERASE FROM users AS u WHERE u._id = ?", &Fixture, &PrepareOptions::default()).unwrap().statement, Statement::Dml(Dml::Erase { .. })));
}

/// A row whose lifetime ended is absent to every statement but an erase, whose target is every stored version.
#[test]
fn only_the_target_of_an_erase_includes_expired_rows() {
    let includes = |sql: &str| {
        let Statement::Dml(Dml::Erase { input, .. } | Dml::Update { input, .. } | Dml::Delete { input, .. }) =
            prepare(sql, &Fixture, &PrepareOptions::default()).unwrap().statement else { panic!("Expected DML") };
        find_scan(&input).includes_expired
    };
    assert!(includes("ERASE FROM users WHERE _id = 1"));
    assert!(!includes("DELETE FROM users WHERE _id = 1"));
    assert!(!includes("UPDATE users SET region = 'eu' WHERE _id = 1"));
    assert!(!find_scan(&query("SELECT _id FROM users FOR SYSTEM_TIME ALL FOR VALID_TIME ALL")).includes_expired);
}

#[test]
fn database_oid_and_quoted_identifier_are_bound_from_catalog() {
    let relation = query("SELECT \"ExactName\" FROM archive.public.docs");
    assert_eq!(find_scan(&relation).table.name.database, "archive");
    assert_eq!(find_scan(&relation).table.oid, Some(20000));
    assert!(prepare("SELECT exactname FROM docs", &Fixture, &PrepareOptions::default()).is_err());
}

#[test]
fn comments_and_string_semicolons_preserve_statement_spans() {
    let source = "/* one /* nested */ */ SELECT ';' AS x;\nSELECT $2 AS y";
    let parsed = parse(source).unwrap();
    assert_eq!(parsed.len(), 2);
    assert_eq!(&source[parsed[0].span.start..parsed[0].span.start + 6], "SELECT");
    let prepared = prepare("SELECT $2 AS y, ? AS x", &Fixture, &PrepareOptions::default()).unwrap();
    assert_eq!(prepared.parameter_types.keys().copied().collect::<Vec<_>>(), [0, 1]);
    let error = prepare("SELECT missing FROM docs", &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(error.context.get("position"), Some(&serde_json::json!(8)));
}

#[test]
fn aggregate_projection_has_group_then_aggregate_input() {
    let relation = query("SELECT region, sum(price) AS total FROM docs GROUP BY region HAVING count(*) > 0 ORDER BY total DESC NULLS LAST");
    let mut ordered = relation.as_ref();
    while let RelationNode::Project { input, .. } | RelationNode::Rename { input, .. } = ordered.node() { ordered = input; }
    let RelationNode::Sort { input, order_by } = ordered.node() else { panic!("Expected sort") };
    assert!(order_by[0].descending);
    assert!(!order_by[0].nulls_first);
    assert_eq!(relation.schema().fields()[1].name, "total");
    let mut grouped = input.as_ref();
    while !matches!(grouped.node(), RelationNode::Aggregate { .. }) {
        let children = grouped.children();
        assert_eq!(children.len(), 1);
        grouped = children[0];
    }
    let RelationNode::Aggregate { groups, aggregates, .. } = grouped.node() else { unreachable!() };
    assert_eq!(groups.len(), 1);
    assert_eq!(aggregates.len(), 2);
}

#[test]
fn promoting_sum_and_minmax_use_the_argument_computation_type() {
    let integer = LogicalType::Scalar(ScalarType::I32);
    let mixed = LogicalType::join_all([&integer, &LogicalType::Scalar(ScalarType::F64)]);
    let duration = LogicalType::join_all([
        &LogicalType::Scalar(ScalarType::Duration(rtdb_storage_encoding::logical::TimeUnit::Second)),
        &LogicalType::Scalar(ScalarType::Duration(rtdb_storage_encoding::logical::TimeUnit::Nanosecond)),
    ]);
    for (sql, argument, expected) in [
        ("SELECT sum($1) FROM docs", integer.clone(), integer.clone().maybe()),
        ("SELECT sum($1) FROM docs", mixed.clone(), LogicalType::Scalar(ScalarType::F64).maybe()),
        ("SELECT min($1) FROM docs", mixed.clone(), LogicalType::Scalar(ScalarType::F64).maybe()),
        ("SELECT max($1) FROM docs", mixed, LogicalType::Scalar(ScalarType::F64).maybe()),
        ("SELECT avg($1) FROM docs", integer, LogicalType::Scalar(ScalarType::F64).maybe()),
        ("SELECT avg($1) FROM docs", duration, LogicalType::Scalar(ScalarType::Duration(rtdb_storage_encoding::logical::TimeUnit::Nanosecond)).maybe()),
    ] {
        let options = PrepareOptions { parameter_types: BTreeMap::from([(0, argument)]), ..Default::default() };
        let Statement::Query(query) = prepare(sql, &Fixture, &options).unwrap().statement else { panic!("Expected query") };
        assert_eq!(query.schema().fields()[0].data_type, expected);
    }
}

#[test]
fn minmax_planning_rejects_incomparable_and_unsupported_argument_types() {
    for (argument, code) in [
        (
            LogicalType::join_all([&LogicalType::Scalar(ScalarType::I64), &LogicalType::Scalar(ScalarType::Utf8)]),
            "rtdb.query-operators/incomparable-min-max-types",
        ),
        (LogicalType::Scalar(ScalarType::Bool), "rtdb.query-operators/unsupported-min-max-type"),
        (LogicalType::list(LogicalType::Scalar(ScalarType::I64)), "rtdb.query-operators/unsupported-min-max-type"),
    ] {
        let options = PrepareOptions { parameter_types: BTreeMap::from([(0, argument)]), ..Default::default() };
        let error = prepare("SELECT MIN($1) AS m FROM docs", &Fixture, &options).unwrap_err();
        assert_eq!(error.code.name, code);
    }
}

#[test]
fn temporal_literal_plan_errors_report_diagnostics() {
    let options = PrepareOptions::default();
    for (constructor, input, key) in [
        ("DATE", "2030- 01-01", "d-str"),
        ("TIME", "bad", "t-str"),
        ("TIMESTAMP", "bad", "ts-str"),
        ("INTERVAL", "bad", "i-str"),
    ] {
        let source = format!("INSERT INTO foo (_id, v) VALUES (1, {constructor} '{input}')");
        let error = prepare(&source, &Fixture, &options).unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/sql-error");
        assert!(error.message.as_deref().unwrap().starts_with(&format!("Errors planning SQL statement:\n  - Cannot parse {}: ", constructor.to_ascii_lowercase())));
        assert_eq!(error.context["errors"][0][key], input);
    }
}

#[test]
fn a_bulk_insert_reports_each_bad_date_once_in_input_order() {
    let rows = (0..512).map(|id| {
        let date = match id {
            0 | 511 => "bad",
            213 => "other",
            _ => "2020-01-01",
        };
        format!("({id}, DATE '{date}')")
    }).collect::<Vec<_>>().join(", ");
    let sql = format!("INSERT INTO foo (_id, _valid_from) VALUES {rows}");
    let error = prepare(&sql, &Fixture, &PrepareOptions::default()).unwrap_err();
    assert_eq!(error.code.name, "rtdb.sql/sql-error");
    let errors = error.context["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 3);
    assert_eq!(errors[0]["d-str"], "bad");
    assert_eq!(errors[1]["d-str"], "other");
    assert_eq!(errors[2]["d-str"], "bad");
}

#[test]
fn temporal_period_specifications_follow_xtdb_grammar_and_reject_misplaced_clauses() {
    let options = PrepareOptions::default();
    for rejected in [
        // Misplaced temporal clauses that previously vanished silently.
        "SELECT * FROM foo AS f FOR ALL VALID_TIME",
        "SELECT * FROM foo f FOR ALL VALID_TIME",
        "SELECT * FROM (SELECT 1) AS x FOR ALL VALID_TIME",
        "INSERT INTO foo FOR ALL VALID_TIME (_id) VALUES (1)",
        "UPDATE foo AS f FOR PORTION OF VALID_TIME FROM DATE '2020-01-01' TO DATE '2021-01-01' SET price = 1",
        "DELETE FROM foo AS f FOR ALL VALID_TIME",
        "ERASE FROM foo AS f FOR ALL VALID_TIME",
        "CREATE TABLE foo FOR ALL VALID_TIME (a INT)",
        // Invalid ONLY combinations.
        "SELECT * FROM foo FOR SYSTEM_TIME ONLY FROM DATE '2020-01-01' TO DATE '2021-01-01'",
        "SELECT * FROM foo FOR VALID_TIME ONLY ALL",
        "SELECT * FROM foo FOR VALID_TIME ONLY AS OF DATE '2020-01-01'",
        "SELECT * FROM foo FOR VALID_TIME ONLY BETWEEN DATE '2020-01-01' AND DATE '2021-01-01'",
        "SELECT * FROM foo FOR VALID_TIME ONLY FROM DATE '2020-01-01'",
        "SELECT * FROM foo FOR ALL VALID_TIME ONLY",
        "UPDATE foo FOR VALID_TIME ONLY FROM DATE '2020-01-01' TO DATE '2021-01-01' SET price = 1",
        "DELETE FROM foo FOR VALID_TIME ONLY FROM DATE '2020-01-01' TO DATE '2021-01-01'",
        // Invalid PORTION OF combinations.
        "SELECT * FROM foo FOR PORTION OF VALID_TIME FROM DATE '2020-01-01' TO DATE '2021-01-01'",
        "SELECT * FROM foo FOR PORTION OF SYSTEM_TIME FROM DATE '2020-01-01' TO DATE '2021-01-01'",
        "UPDATE foo FOR ALL PORTION OF VALID_TIME SET price = 1",
        "UPDATE foo FOR PORTION OF VALID_TIME ALL SET price = 1",
        "UPDATE foo FOR PORTION OF VALID_TIME AS OF DATE '2020-01-01' SET price = 1",
        "UPDATE foo FOR PORTION OF VALID_TIME BETWEEN DATE '2020-01-01' AND DATE '2021-01-01' SET price = 1",
        "UPDATE foo FOR PORTION OF VALID_TIME ONLY FROM DATE '2020-01-01' TO DATE '2021-01-01' SET price = 1",
        // Missing TO in query / SETTING DEFAULT FROM clauses.
        "SELECT * FROM foo FOR VALID_TIME FROM DATE '2020-01-01'",
        "SELECT * FROM foo FOR SYSTEM_TIME FROM DATE '2020-01-01'",
        "SETTING DEFAULT VALID_TIME FROM DATE '2020-01-01' SELECT * FROM foo",
        "SETTING DEFAULT SYSTEM_TIME FROM DATE '2020-01-01' SELECT * FROM foo",
        // Invalid PATCH temporal clauses.
        "PATCH INTO foo FOR VALID_TIME AS OF DATE '2020-01-01' RECORDS {_id: 1}",
        "PATCH INTO foo FOR VALID_TIME BETWEEN DATE '2020-01-01' AND DATE '2021-01-01' RECORDS {_id: 1}",
        "PATCH INTO foo FOR VALID_TIME ONLY FROM DATE '2020-01-01' TO DATE '2021-01-01' RECORDS {_id: 1}",
        "PATCH INTO foo FOR SYSTEM_TIME ALL RECORDS {_id: 1}",
        // Truncated temporal clauses without an extent.
        "SELECT * FROM foo FOR VALID_TIME",
        "SELECT * FROM foo FOR SYSTEM_TIME",
    ] {
        assert!(prepare(rejected, &Fixture, &options).is_err(), "expected rejection: {rejected}");
    }

    for accepted in [
        "SELECT * FROM foo FOR ALL VALID_TIME FOR ALL SYSTEM_TIME AS f",
        "SELECT * FROM foo FOR VALID_TIME ONLY FROM DATE '2020-01-01' TO NULL AS f",
        "UPDATE foo FOR PORTION OF VALID_TIME FROM DATE '2020-01-01' AS f SET price = 1",
        "DELETE FROM foo FOR VALID_TIME FROM DATE '2020-01-01' AS f",
        "PATCH INTO foo FOR PORTION OF VALID_TIME FROM DATE '2020-01-01' RECORDS {_id: 1}",
        "SELECT SUBSTRING('abcdef' FROM 1 FOR valid_time) FROM (VALUES (3)) t(valid_time)",
    ] {
        assert!(prepare(accepted, &Fixture, &options).is_ok(), "expected acceptance: {accepted}");
    }
}

fn parse(sql: &str) -> rtdb_value::error::Result<Vec<rtdb_sql::ParsedStatement<'_>>> {
    rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
