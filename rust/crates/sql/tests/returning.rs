use rtdb_storage_encoding::ordered::StructFields;
use std::collections::BTreeSet;
use rtdb_plan::{Catalog, QualifiedTable, Statement, TableBinding};
use rtdb_sql::{PrepareOptions};
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::error::Result};

struct Fixture;
impl Catalog for Fixture {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        Ok(Some(TableBinding::new(name.clone(), Some(16384), StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("foo".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]))))
    }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

#[test]
fn returning_binds_the_mutation_row_image_and_projection_names() {
    for sql in [
        "INSERT INTO docs (_id,foo) VALUES (1,'bar') RETURNING docs._id AS id, foo",
        "INSERT INTO docs RECORDS {_id:1,foo:'bar'} RETURNING _id AS id, foo",
        "UPDATE docs AS d SET foo='toto' WHERE _id=1 RETURNING d._id AS id, d.foo",
        "DELETE FROM docs WHERE _id=1 RETURNING _id AS id, foo",
    ] {
        let prepared = prepare(sql, &Fixture, &PrepareOptions::default()).unwrap();
        let Statement::Dml(dml) = prepared.statement else { panic!("Expected DML") };
        let fields = dml.returning().unwrap().schema.fields();
        assert_eq!(fields.iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["id", "foo"]);
        assert_eq!(prepared.source, sql);
        assert_eq!(parse(sql).unwrap()[0].span.end, sql.len());
    }
}

#[test]
fn returning_parameters_follow_mutation_parameters() {
    for (sql, count) in [
        ("INSERT INTO docs (_id,foo) VALUES (?,?) RETURNING ?", 3),
        ("INSERT INTO docs RECORDS {_id:?,foo:?} RETURNING $9", 9),
        ("UPDATE docs SET foo=$3 WHERE _id=? RETURNING ?", 3),
        ("DELETE FROM docs WHERE _id=? RETURNING ?, $5", 5),
    ] {
        assert_eq!(parse(sql).unwrap()[0].parameter_count(), count, "{sql}");
        assert!(prepare(sql, &Fixture, &PrepareOptions::default()).is_ok(), "{sql}");
    }
}

#[test]
fn valid_insert_returning_preserves_the_values_planning_error() {
    let prefix = "INSERT INTO docs VALUES (1)";
    let with_returning = format!("{prefix} RETURNING \"select\"");
    assert!(parse(&with_returning).is_ok());

    let options = PrepareOptions::default();
    let expected = prepare(prefix, &Fixture, &options).unwrap_err();
    assert!(expected.message.as_deref().unwrap().contains("INSERT with VALUES needs column name list"));
    assert_eq!(prepare(&with_returning, &Fixture, &options).unwrap_err(), expected);
}

#[test]
fn update_scalar_subqueries_remain_valid_with_returning() {
    let sql = "UPDATE docs SET foo = (SELECT 'toto') WHERE _id = 1 RETURNING foo";
    assert!(parse(sql).is_ok());
    assert!(prepare(sql, &Fixture, &PrepareOptions::default()).is_ok());
}

#[test]
fn returning_requires_select_list_syntax_and_is_rejected_by_erase_and_patch() {
    for returning in ["x FROM docs", "x WHERE TRUE", "x ORDER BY x", "x LIMIT 1", "x UNION SELECT 1", "x+", "f(", "* EXCLUDE ()"] {
        let sql = format!("INSERT INTO docs (_id) VALUES (1) RETURNING {returning}");
        assert!(parse(&sql).is_err(), "{sql}");
    }
    for sql in [
        "ERASE FROM docs RETURNING *",
        "PATCH INTO docs RECORDS {_id:1} RETURNING *",
        "INSERT INTO docs (_id) VALUES (1) RETURNING missing",
        "DELETE FROM docs RETURNING unknown_function(1)",
        "DELETE FROM docs RETURNING COUNT(*)",
        "DELETE FROM docs RETURNING ROW_NUMBER() OVER ()",
    ] {
        assert!(prepare(sql, &Fixture, &PrepareOptions::default()).is_err(), "{sql}");
    }
    let sql = "INSERT INTO docs (_id) VALUES (1) RETURNING x WHERE TRUE";
    assert!(parse(sql).is_err());
}

fn parse(sql: &str) -> rtdb_value::error::Result<Vec<rtdb_sql::ParsedStatement<'_>>> {
    rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
