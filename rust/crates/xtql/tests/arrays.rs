mod common;

use std::{collections::BTreeSet};
use common::evaluate_async;
use rtdb_plan::{Catalog, QualifiedTable, RelationNode, Statement, TableBinding};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::error::Result};
use rtdb_xtql::{CompileOptions};

struct EmptyCatalog;
impl Catalog for EmptyCatalog {
    fn default_database(&self) -> &str { "xtdb" }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from(["xtdb".into()]) }
    fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
    fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
}

async fn project(expression: &str) -> (LogicalType, Value) {
    let (ty, value) = evaluated(expression).await;
    (ty, value.unwrap())
}

async fn evaluated(expression: &str) -> (LogicalType, Result<Value>) {
    let source = format!("(-> (rel [{{}}] []) (return {{:v {expression}}}))");
    let Statement::Query(relation) = compile(&source, &EmptyCatalog, &CompileOptions::default()).unwrap().statement else { panic!() };
    let RelationNode::Project { input, expressions } = relation.node() else { panic!() };
    let expression = &expressions[0].expr;
    (expression.data_type(), evaluate_async(expression, input.schema(), &[], &common::TestEnv::utc().eval()).await)
}

#[tokio::test]
async fn xtql_array_functions_keep_the_shared_type_and_reader_contract() {
    for (source, expected) in [
        ("(array-upper [1 2] 1)", Value::I32(2)),
        ("(array-lower [] 1)", Value::I32(1)),
        ("(array_length [] 1)", Value::I32(0)),
        ("(trim-array [42 43] 1)", Value::list(vec![Value::I64(42)])),
        ("(trim_array [42] 1)", Value::list(vec![])),
        ("(cardinality (trim-array [1 2] -1))", Value::I32(3)),
        ("(nth (trim-array [1 2] -1) 0)", Value::I64(1)),
        ("(array-lower (trim-array [] -2147483648) 1)", Value::I32(1)),
        ("(nth (trim-array [] -2147483648) -1)", Value::Null),
        ("(trim-array nil 1)", Value::Null),
    ] { assert_eq!(project(source).await.1, expected, "{source}"); }
    assert_eq!(project("(array-length [1 2] 1)").await.0, LogicalType::Scalar(ScalarType::I32));
    assert_eq!(project("(trim-array [42 43] 1)").await.0, LogicalType::list(LogicalType::Scalar(ScalarType::I64)));
}

#[tokio::test]
async fn the_count_of_an_oversized_array_is_reached_before_the_overflow_only_where_it_can_be_null() {
    for (counts, code) in [
        (["(/ 1 0)", "(if true (/ 1 0) 0)", "(coalesce nil (/ 1 0))"], "rtdb.lang/overflow-error"),
        (["(if (= (/ 1 0) 0) 0 1)", "(if true (/ 1 0) nil)", "(coalesce (/ 1 0) 0)"], "rtdb.lang/division-by-zero"),
    ] {
        for count in counts {
            let refused = evaluated(&format!("(trim-array (trim-array [] -2147483648) {count})")).await.1.unwrap_err();
            assert_eq!(refused.code.name, code, "{count}");
        }
    }
    assert_eq!(project("(trim-array (trim-array [] -2147483648) (if true nil (/ 1 0)))").await.1, Value::Null);
}

fn compile(source: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_xtql::CompileOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_xtql::compile_in(source, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}

/// (Unrun.)
#[tokio::test]
async fn a_real_beside_an_integer_that_outgrew_its_type_is_a_real_wherever_it_goes() {
    let real = "(cast 0.5 #xt/type :f32)";
    let grown = "(* (cast 2000000000 #xt/type :i32) (cast 2 #xt/type :i32))";
    let (planned, sum) = (LogicalType::Scalar(ScalarType::F32), Value::F32(4_000_000_000.0));
    assert_eq!(project(&format!("(+ {real} {grown})")).await, (planned.clone(), sum.clone()));
    assert_eq!(project(&format!("[(+ {grown} {real})]")).await, (LogicalType::list(planned), Value::list(vec![sum])));
    assert_eq!(project(&format!("(mod {real} {grown})")).await, (LogicalType::Scalar(ScalarType::F32), Value::F32(0.5)));
}

/// (Unrun.) The first operand can be a REAL or an integer, so the plan holds both types, and no row gives a DOUBLE.
#[tokio::test]
async fn an_operand_that_is_a_real_in_one_row_and_an_integer_in_another_gives_no_double() {
    let grown = "(* (cast 2000000000 #xt/type :i32) (cast 2 #xt/type :i32))";
    for (real, sum) in [(true, Value::F32(4_000_000_000.0)), (false, Value::I64(4_000_000_001))] {
        let operand = format!("(if {real} (cast 0.5 #xt/type :f32) (cast 1 #xt/type :i32))");
        let (planned, value) = project(&format!("(+ {operand} {grown})")).await;
        assert_eq!(value, sum);
        assert!(!planned.legs().contains(&LogicalType::Scalar(ScalarType::F64)), "{planned:?}");
    }
}
