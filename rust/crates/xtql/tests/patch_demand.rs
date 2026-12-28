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

async fn project(expression: &str, effects: &rtdb_effects::Effects) -> Result<(LogicalType, Value)> {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))");
    let Statement::Query(relation) = compile(&source, &EmptyCatalog, &CompileOptions::default())?.statement else { panic!() };
    let RelationNode::Project { input, expressions } = relation.node() else { panic!() };
    let expression = &expressions[0].expr;
    let env = common::TestEnv::utc().with_effects(effects.clone());
    Ok((expression.data_type(), evaluate_async(expression, input.schema(), &[], &env.eval()).await?))
}

#[test]
fn patch_fields_preserve_continuation_controls_and_lazy_lists() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        assert_eq!(project("(. (_patch (sleep (cast 5 #xt/type [:duration :milli])) {:v 7}) v)", &effects).await.unwrap().1,Value::I64(7));
        assert_eq!(effects.monotonic().now(),start);
        assert_eq!(project("(. (_patch {:v 7 :unused [(/ 1 0)]} {:v nil}) v)", &effects).await.unwrap().1,Value::I64(7));
        assert_eq!(project("(. (_patch {:v (/ 1 0)} {:v 7}) v)", &effects).await.unwrap_err().code.name,"rtdb.lang/division-by-zero");
    });
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
