mod common;

use std::{collections::BTreeSet, time::Duration};
use rtdb_expr::evaluate_async;
use rtdb_plan::{Catalog, QualifiedTable, RelationNode, Statement, TableBinding};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result, value::Value};
use rtdb_xtql::{CompileOptions};

struct EmptyCatalog;
impl Catalog for EmptyCatalog {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

async fn project(expression: &str, effects: &rtdb_effects::Effects) -> (LogicalType, Value) {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))");
    let Statement::Query(relation) = compile(&source, &EmptyCatalog, &CompileOptions::default()).unwrap().statement else { panic!() };
    let RelationNode::Project { input, expressions } = relation.node() else { panic!() };
    let expression = &expressions[0].expr;
    let env = common::TestEnv::utc().with_effects(effects.clone());
    (expression.data_type(), evaluate_async(expression, input.schema(), &[], &env.eval()).await.unwrap())
}

#[test]
fn expression_random_and_duration_sleep_have_reference_types_and_timing() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let (ty, value) = project("(random)", &effects).await;
        assert_eq!(ty, LogicalType::Scalar(ScalarType::F64));
        let Value::F64(value) = value else { panic!() };
        assert!((0.0..1.0).contains(&value));
        let start = effects.monotonic().now();
        assert_eq!(project("(sleep (cast 0.125 #xt/type [:duration :milli]))", &effects).await, (LogicalType::Null, Value::Null));
        assert_eq!(effects.monotonic().now().saturating_duration_since(start), Duration::from_millis(125));
        assert_eq!(project("(sleep nil)", &effects).await, (LogicalType::Null, Value::Null));
    });
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
