mod common;

use std::time::Duration;
use rtdb_budget::memory::MemoryBudget;
use {rtdb_expr::evaluate_async, rtdb_budget::allocation::AllocationScope as EvaluationScope};
use rtdb_plan::{BinaryOp as B,Expr,Schema,UnaryOp as U};
use rtdb_value::{error::Result, logical::TimeUnit, value::Value as V};

fn int(value: i64) -> Expr { Expr::Literal(V::I64(value)) }
fn null() -> Expr { Expr::Literal(V::Null) }
fn divide() -> Expr { Expr::binary(B::Divide,int(1),int(0)) }
fn call(name: &str,args: Vec<Expr>) -> Expr { let return_type = rtdb_plan::FunctionId::from(name).signature_with_args(&args).unwrap();Expr::Call { name: name.into(),args,return_type } }
fn sleep() -> Expr { call("sleep",vec![Expr::Literal(V::Duration { value: 5,unit: TimeUnit::Millisecond })]) }
fn record(name: &str,value: Expr) -> Expr { Expr::Struct(vec![(name.into(),value)]) }
fn field(expr: Expr,name: &str) -> Expr { let data_type = rtdb_plan::field_type(&expr.data_type(),name);Expr::Field { expr: Box::new(expr),name: name.into(),data_type } }
async fn run_with(expr: &Expr, effects: Option<&rtdb_effects::Effects>) -> Result<V> {
    let memory = MemoryBudget::new(32 << 20);
    let result = {
        let scope = EvaluationScope::new(&memory)?;
        let mut env = common::TestEnv::utc();
        if let Some(effects) = effects { env = env.with_effects(effects.clone()); }
        let context = env.eval_with_scope(&scope);
        evaluate_async(expr,&Schema::default(),&[],&context).await
    };
    assert_eq!(memory.used_bytes(),0);result
}
async fn run(expr: &Expr) -> Result<V> { run_with(expr, None).await }

#[test]
fn patch_null_left_payload_is_discarded_but_struct_controls_remain_eager() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        assert_eq!(run_with(&field(call("_patch",vec![sleep(),record("v",int(7))]),"v"), Some(&effects)).await.unwrap(),V::I64(7));
        assert_eq!(run_with(&Expr::unary(U::IsNull,call("_patch",vec![sleep(),record("v",int(7))])), Some(&effects)).await.unwrap(),V::Bool(false));
        assert_eq!(effects.monotonic().now(),start);
        let right = record("v",call("nullif",vec![sleep(),null()]));
        assert_eq!(run_with(&Expr::unary(U::IsNull,call("_patch",vec![sleep(),right])), Some(&effects)).await.unwrap(),V::Bool(false));
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),Duration::from_millis(5));
        let boxed = Expr::Case { branches: vec![(Expr::Literal(V::Bool(true)),sleep())],otherwise: Box::new(Expr::Struct(vec![])) };
        assert_eq!(run_with(&field(call("_patch",vec![boxed,record("v",int(7))]),"v"), Some(&effects)).await.unwrap(),V::I64(7));
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),Duration::from_millis(10));
    });
}

#[tokio::test]
async fn patch_preserves_struct_construction_and_lazy_nested_field_readers() {
    let expression = field(call("_patch",vec![record("v",divide()),record("v",int(7))]),"v");
    assert_eq!(run(&expression).await.unwrap_err().code,"xtdb.expression/division-by-zero");
    let left = Expr::Struct(vec![("v".into(),int(7)),("unused".into(),Expr::List(vec![divide()]))]);
    assert_eq!(run(&field(call("_patch",vec![left,record("v",null())]),"v")).await.unwrap(),V::I64(7));
}
