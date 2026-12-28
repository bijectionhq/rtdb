mod common;

use std::collections::BTreeSet;
use common::evaluate_async;
use rtdb_plan::{Catalog, QualifiedTable, RelationNode, Statement, TableBinding};
use {rtdb_storage_encoding::{logical::LogicalType, value::Value}, rtdb_value::error::Result};
use rtdb_xtql::{CompileOptions};

struct EmptyCatalog;
impl Catalog for EmptyCatalog {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

async fn project(expression: &str, effects: Option<&rtdb_effects::Effects>) -> Result<(LogicalType, Value)> {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))");
    let Statement::Query(relation) = compile(&source, &EmptyCatalog, &CompileOptions::default())?.statement else { panic!() };
    let RelationNode::Project { input, expressions } = relation.node() else { panic!() };
    let expression = &expressions[0].expr;
    let mut env = common::TestEnv::utc();
    if let Some(effects) = effects { env = env.with_effects(effects.clone()); }
    Ok((expression.data_type(), evaluate_async(expression, input.schema(), &[], &env.eval()).await?))
}

#[tokio::test]
async fn xtql_registered_math_calls_keep_the_shared_numeric_results() {
    for (source, expected) in [("(log10 100)",Value::F64(2.0)),("(sinh 0)",Value::F64(0.0)),("(cosh 0)",Value::F64(1.0)),("(tanh 0)",Value::F64(0.0)),("(double 7)",Value::F64(7.0)),("(mod -5 3)",Value::I64(1))] {
        assert_eq!(project(source, None).await.unwrap().1,expected);
    }
}

#[test]
fn xtql_mod_discards_payloads_at_either_null_argument_and_preserves_selection_demands() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        for source in [
            "(mod nil (/ 1 0))", "(mod (/ 1 0) nil)",
            "(mod (sleep (cast \"PT0.06S\" #xt/type [:duration :milli])) (/ 1 0))",
            "(mod (/ 1 0) (sleep (cast \"PT0.06S\" #xt/type [:duration :milli])))",
        ] {
            assert_eq!(project(source, Some(&effects)).await.unwrap(), (LogicalType::Null,Value::Null), "{source}");
        }
        assert_eq!(effects.monotonic().now(), start);
        for source in ["(mod (if (= (/ 1 0) 0) 1 2) nil)", "(mod (if true (/ 1 0) nil) nil)"] {
            assert_eq!(project(source, Some(&effects)).await.unwrap_err().code.name, "rtdb.lang/division-by-zero", "{source}");
        }
    });
}

#[tokio::test]
async fn xtql_mod_requires_exactly_two_arguments() {
    for source in ["(mod)","(mod 1)","(mod 1 2 3)"] { assert!(project(source, None).await.is_err(),"{source}"); }
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
