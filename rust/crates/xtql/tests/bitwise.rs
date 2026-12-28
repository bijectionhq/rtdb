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
async fn xtql_bitwise_functions_share_signed_scalar_dispatch_and_null_demand() {
    for (source,expected) in [
        ("(bit-not 0)",V::I64(-1)),("(bit-and 6 3)",V::I64(2)),("(bit-or 6 3)",V::I64(7)),
        ("(bit-xor 6 3)",V::I64(5)),("(bit-shift-left 1 -1)",V::I64(i64::MIN)),("(bit-shift-right -4 1)",V::I64(-2)),
        ("(bit-and (/ 1 0) nil)",V::Null),("(bit-shift-left (cast 127 #xt/type :i8) 1)",V::I8(-2)),
    ] { assert_eq!(project(source).await.unwrap(),expected,"{source}"); }
    for source in ["(bit-not)","(bit-and 1)","(bit-or 1 2 3)","(bit-xor true 1)","(bit-shift-right 1.0 2)"] { assert!(project(source).await.is_err(),"{source}"); }
    assert_eq!(project("(bit-shift-left (cast 1 #xt/type :i8) 2147483648)").await.unwrap_err().code.name,"rtdb.lang/overflow-error");
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
