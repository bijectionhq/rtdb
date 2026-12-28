mod common;

use std::collections::BTreeSet;
use common::evaluate;
use rtdb_plan::{Catalog,QualifiedTable,RelationNode,Statement,TableBinding};
use {rtdb_value::error::Result, rtdb_storage_encoding::value::Value};
use rtdb_xtql::{CompileOptions};

struct Empty;
impl Catalog for Empty {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self,_: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self,_: &str) -> Result<Vec<TableBinding>> { Ok(vec![]) }
}
fn project(expression: &str) -> Result<Value> {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))");
    let Statement::Query(relation) = compile(&source,&Empty,&CompileOptions::default())?.statement else { panic!() };
    let RelationNode::Project { input,expressions } = relation.node() else { panic!() };
    evaluate(&expressions[0].expr,input.schema(),&[],&common::TestEnv::utc().eval())
}
#[test]
fn xtql_set_equality_rejects_nested_and_unselected_type_pairs() {
    for expression in ["(= #{} #{})","(<> #{} #{})","(= [#{}] [#{} 1])","(= {:a #{}} {:a #{}})","(if false (= #{} #{}) true)","(distinct-from #{} #{})"] {
        assert!(project(expression).is_err(),"{expression}");
    }
    assert_eq!(project("(= {:a #{}} {:b #{}})").unwrap(),Value::Bool(false));
    assert_eq!(project("(= #{} nil)").unwrap(),Value::Null);
    assert_eq!(project("(=== #{} #{})").unwrap(),Value::Bool(false));
}

/// (Unrun.)
#[test]
fn a_set_of_expressions_holds_no_member_twice() {
    for (expression, members) in [("#{(+ 1 1) 2}", 1), ("#{(+ 1 1) 2 3}", 2), ("#{(+ 1 1) 2.0}", 2), ("#{(* 0.0 -1.0) 0.0}", 2)] {
        assert_eq!(project(&format!("(cardinality {expression})")).unwrap(), Value::I32(members), "{expression}");
    }
    // A product past INT is held as a BIGINT, and so is its difference with itself.
    let wide = "(* (cast 2000000000 #xt/type :i32) (cast 2 #xt/type :i32))";
    let zeros = format!("#{{(- {wide} {wide}) (cast 0 #xt/type :i32)}}");
    assert_eq!(project(&zeros).unwrap(), Value::Set(vec![Value::I32(0)]));
    assert_eq!(project(&format!("(cardinality {zeros})")).unwrap(), Value::I32(1));
    assert!(project(&format!("(cardinality #{{{wide}}})")).is_err());
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
