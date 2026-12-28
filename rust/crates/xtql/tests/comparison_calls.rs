mod common;

use std::collections::BTreeSet;
use common::evaluate_async;
use rtdb_plan::{Catalog, QualifiedTable, RelationNode, Statement, TableBinding};
use {rtdb_value::error::Result, rtdb_storage_encoding::value::Value as V};
use rtdb_xtql::{CompileOptions};

struct EmptyCatalog;
impl Catalog for EmptyCatalog {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}
async fn project(expression: &str) -> Result<V> {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))");
    let Statement::Query(relation) = compile(&source,&EmptyCatalog,&CompileOptions::default())?.statement else { panic!("query") };
    let RelationNode::Project { input,expressions } = relation.node() else { panic!("projection") };
    evaluate_async(&expressions[0].expr,input.schema(),&[],&common::TestEnv::utc().eval()).await
}

#[tokio::test]
async fn xtql_generic_comparison_calls_keep_magnitudes_null_order_and_type_admission() {
    for (source,expected) in [
        (r#"(compare "ab" "cb")"#,V::I32(-512)),
        ("(compare 9007199254740993 9007199254740992)",V::I32(1)),
        ("(compare (/ 1 0) nil)",V::Null),
        ("(compare-nulls-first (/ 1 0) nil)",V::I32(1)),
        ("(compare_nulls_last nil (/ 1 0))",V::I32(1)),
        ("(compare-nulls-last nil nil)",V::I32(0)),
    ] { assert_eq!(project(source).await.unwrap(),expected,"{source}"); }
    for source in ["(compare 1)","(compare [] [])",r#"(compare "x" 1)"#,"(compare-nulls-first 1 2 3)"] { assert!(project(source).await.is_err(),"{source}"); }
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
