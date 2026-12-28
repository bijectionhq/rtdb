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
async fn xtql_description_and_access_method_property_functions_return_null() {
    for source in ["(col-description 12345 1)", "(pg-indexam-has-property 403 \"can_order\")", "(col_description nil nil)"] {
        assert_eq!(project(source, None).await.unwrap(), (LogicalType::Null, Value::Null));
    }
}

#[test]
fn xtql_null_catalogue_calls_discard_payloads_but_keep_control_and_union_demands() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        for source in [
            "(col-description (/ 1 0) 1)", "(pg-indexam-has-property (/ 1 0) \"anything\")",
            "(col-description nil (/ 1 0))", "(col-description (/ 1 0) nil)",
            "(pg-indexam-has-property nil (/ 1 0))", "(pg-indexam-has-property (/ 1 0) nil)",
            "(col-description (sleep (cast 60.0 #xt/type [:duration :milli])) 1)",
            "(pg-indexam-has-property 1 (sleep (cast 60.0 #xt/type [:duration :milli])))",
        ] {
            assert_eq!(project(source, Some(&effects)).await.unwrap(), (LogicalType::Null,Value::Null), "{source}");
        }
        assert_eq!(effects.monotonic().now(), start);
        for source in [
            "(col-description (if (= (/ 1 0) 0) 1 2) 1)",
            "(col-description (if true (/ 1 0) nil) 1)",
            "(pg-indexam-has-property (if true (/ 1 0) nil) \"anything\")",
        ] {
            assert_eq!(project(source, Some(&effects)).await.unwrap_err().code.name, "rtdb.lang/division-by-zero", "{source}");
        }
    });
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
