mod common;

use rtdb_storage_encoding::ordered::StructFields;
use std::collections::BTreeSet;
use common::evaluate_async;
use rtdb_plan::{Catalog, QualifiedTable, RelationNode, Statement, TableBinding};
use {rtdb_value::error::Result, rtdb_storage_encoding::value::Value as V};
use rtdb_xtql::CompileOptions;

struct EmptyCatalog;
impl Catalog for EmptyCatalog {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

async fn project(expression: &str, argument: V, scope: &rtdb_budget::allocation::AllocationScope) -> Result<V> {
    let source = format!("(fn [x] (-> (rel [{{}}] []) (return {{:v {expression}}})))");
    let options = CompileOptions { parameter_types: vec![argument.logical_type()], ..Default::default() };
    let Statement::Query(relation) = compile(&source, &EmptyCatalog, &options)?.statement else { panic!("query") };
    let RelationNode::Project { input, expressions } = relation.node() else { panic!("projection") };
    let env = common::TestEnv::utc();
    let params = [argument];
    evaluate_async(&expressions[0].expr, input.schema(), &[], &env.eval_with_scope(scope).with_parameters(rtdb_eval::Parameters::Values(&params))).await
}

#[tokio::test]
async fn xtql_named_fields_and_generic_calls_preserve_their_distinct_field_metadata() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
    let scope = rtdb_budget::allocation::AllocationScope::new(&memory).unwrap();
    for (source, expected) in [
        ("(. {:a false} a)", V::Bool(false)),
        ("(. (/ 1 0) absent)", V::Null),
        ("(get-field (/ 1 0))", V::Null),
    ] {
        assert_eq!(project(source, V::Null, &scope).await.unwrap(), expected, "{source}");
    }
    assert_eq!(project("(. {:a (/ 1 0)} absent)", V::Null, &scope).await.unwrap_err().code.name, "rtdb.lang/division-by-zero");
    assert_eq!(project("(get_field x)", V::Struct(StructFields::from([("".into(), V::I64(4))])), &scope).await.unwrap(), V::I64(4));
    assert_eq!(project("(. {:Foo-Bar 7} Foo-Bar)", V::Null, &scope).await.unwrap(), V::Null);
    assert_eq!(project("(. {:Foo-Bar 7} foo_bar)", V::Null, &scope).await.unwrap(), V::I64(7));
    for source in ["(get-field)", "(get-field x x)"] {
        assert!(project(source, V::Null, &scope).await.is_err(), "{source}");
    }
    for source in ["(. nil a)", "(. false a)", "(. x :a)"] {
        assert!(project(source, V::Null, &scope).await.is_err(), "{source}");
    }
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
