mod common;

use std::collections::BTreeSet;
use rtdb_plan::{Catalog, QualifiedTable, TableBinding};
use {rtdb_storage_encoding::{logical::LogicalType, value::Value}, rtdb_value::error::Result};
use rtdb_xtql::{CompileOptions};

struct EmptyCatalog;
impl Catalog for EmptyCatalog {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

async fn project(expression: &str, effects: &rtdb_effects::Effects) -> Result<(LogicalType, Value)> {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))");
    let prepared = compile(&source, &EmptyCatalog, &CompileOptions::default())?;
    common::evaluate_projection(prepared, effects).await
}

#[test]
fn xtql_between_macros_retain_once_binding_and_symmetry() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        assert_eq!(project("(between-symmetric (coalesce (nullif (sleep (cast \"PT0.005S\" #xt/type [:duration :milli])) nil) 7) 10 5)", &effects).await.unwrap().1,Value::Bool(true));
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),std::time::Duration::from_millis(5));
        assert_eq!(project("(between 7 10 5)", &effects).await.unwrap().1,Value::Bool(false));
        assert_eq!(project("(between-symmetric 7 nil 5)", &effects).await.unwrap().1,Value::Null);
        assert!(project("(between 1 2)", &effects).await.is_err());
        assert!(project("(between-symmetric 1 2 3 4)", &effects).await.is_err());
    });
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

#[test]
fn xtql_compares_two_byte_kinds_by_signed_bytes() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        for (expression, expected) in [("(< :é \"z\")", true), ("(> :é \"a\")", false), ("(between :é \"a\" \"ü\")", false)] {
            assert_eq!(project(expression, &effects).await.unwrap().1, Value::Bool(expected), "{expression}");
        }
    });
}
