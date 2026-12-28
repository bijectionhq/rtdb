mod common;

use std::collections::BTreeSet;
use common::evaluate_async;
use rtdb_plan::{Catalog,QualifiedTable,RelationNode,Statement,TableBinding};
use {rtdb_value::error::Result, rtdb_storage_encoding::value::Value as V};
use rtdb_xtql::{CompileOptions};

struct Empty;
impl Catalog for Empty {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self,_: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self,_: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

async fn project(source: &str) -> Result<V> {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {source}}}))");
    let Statement::Query(relation) = compile(&source,&Empty,&CompileOptions::default())?.statement else { panic!() };
    let RelationNode::Project { input,expressions } = relation.node() else { panic!() };
    evaluate_async(&expressions[0].expr,input.schema(),&[],&common::TestEnv::utc().eval()).await
}

#[tokio::test]
async fn the_zero_interval_spelling_reads_as_zero() {
    for source in ["\"P\"","\"PT\"","\"-P\""] {
        assert_eq!(project(&format!("#xt/interval {source}")).await.unwrap(),V::IntervalYearMonth(0),"{source}");
    }
    let sum = project("(+ #xt/interval \"PT-23H-59M-59.001S\" #xt/interval \"P\")").await.unwrap();
    assert_eq!(sum,V::IntervalMonthDayMicro { months: 0,days: 0,nanoseconds: -86_399_001_000_000 });
    assert!(project("#xt/duration \"PT\"").await.is_err());
}

#[tokio::test]
async fn a_period_duration_past_interval_range_raises_the_expression_overflow() {
    let error = project("#xt/period-duration [\"P200000000Y\" \"PT0S\"]").await.unwrap_err();
    assert_eq!(error.code.name,"rtdb.lang/overflow-error");
    assert_eq!(error.message.as_deref(),Some("data exception - overflow error"));
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
