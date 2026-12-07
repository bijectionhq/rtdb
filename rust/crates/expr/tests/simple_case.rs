mod common;

use std::time::Duration;
use rtdb_budget::memory::MemoryBudget;
use {rtdb_expr::{evaluate, evaluate_async}, rtdb_budget::allocation::AllocationScope as EvaluationScope};
use rtdb_plan::{BinaryOp as B,CastTarget,Expr,Schema};
use rtdb_value::{logical::{LogicalType as L, ScalarType as S, TimeUnit}, error::Result, value::Value as V};

fn value(value: V) -> Expr { Expr::Literal(value) }
fn int(n: i64) -> Expr { value(V::I64(n)) }
fn null() -> Expr { value(V::Null) }
fn divide() -> Expr { Expr::binary(B::Divide,int(1),int(0)) }
fn call(name: &str,args: Vec<Expr>) -> Expr {
    let return_type = rtdb_plan::FunctionId::from(name).signature_with_args(&args).unwrap();
    Expr::Call { name: name.into(),args,return_type }
}
fn cast(expr: Expr,target: S) -> Expr { Expr::Cast { expr: Box::new(expr),target: CastTarget::fixed(L::Scalar(target)) } }
fn sleep() -> Expr { call("sleep",vec![value(V::Duration { value: 5,unit: TimeUnit::Millisecond })]) }
fn branch(condition: Expr,yes: Expr,no: Expr) -> Expr { Expr::Case { branches: vec![(condition,yes)],otherwise: Box::new(no) } }
fn run(expr: &Expr) -> Result<V> { evaluate(expr,&Schema::default(),&[],&common::TestEnv::utc().eval()) }
async fn run_async(expr: &Expr, effects: &rtdb_effects::Effects) -> Result<V> {
    let memory = MemoryBudget::new(32 << 20);
    let result = {
        let scope = EvaluationScope::new(&memory)?;
        let env = common::TestEnv::utc().with_effects(effects.clone());
        let context = env.eval_with_scope(&scope);
        evaluate_async(expr,&Schema::default(),&[],&context).await
    };
    assert_eq!(memory.used_bytes(),0);
    result
}

fn simple(operand: Expr,branches: Vec<(Expr,Expr)>,otherwise: Expr) -> Expr { Expr::SimpleCase { operand: Box::new(operand),branches,otherwise: Box::new(otherwise) } }

#[test]
fn simple_case_binds_a_null_operand_once_before_skipping_candidate_controls() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let condition = branch(Expr::binary(B::Eq,divide(),int(0)),int(1),int(2));
        let expr = simple(sleep(),vec![(condition,divide()),(divide(),int(2))],int(7));
        let start = effects.monotonic().now();
        assert_eq!(run_async(&expr, &effects).await.unwrap(),V::I64(7));
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),Duration::from_millis(5));
        let start = effects.monotonic().now();
        assert_eq!(run_async(&Expr::binary(B::Add,expr,null()), &effects).await.unwrap(),V::Null);
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),Duration::from_millis(5));
    });
}

#[test]
fn simple_case_reuses_one_nonnull_operand_across_candidates() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(2),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let operand = Expr::Coalesce(vec![call("nullif",vec![sleep(),null()]),int(7)]);
        let expr = simple(operand,vec![(int(1),divide()),(int(7),int(9)),(divide(),int(10))],int(0));
        let start = effects.monotonic().now();
        assert_eq!(run_async(&expr, &effects).await.unwrap(),V::I64(9));
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),Duration::from_millis(5));
    });
}

#[test]
fn simple_case_keeps_candidate_controls_and_selected_result_boxing() {
    assert_eq!(run(&simple(divide(),vec![(null(),int(1))],int(2))).unwrap_err().code,"xtdb.expression/division-by-zero");
    assert_eq!(run(&simple(int(1),vec![(divide(),int(1))],int(2))).unwrap_err().code,"xtdb.expression/division-by-zero");
    let selected = simple(int(1),vec![(int(1),divide())],int(2));
    assert_eq!(run(&Expr::binary(B::Add,selected,null())).unwrap(),V::Null);
    let selected = simple(int(1),vec![(int(1),divide())],null());
    assert_eq!(run(&Expr::binary(B::Add,selected,null())).unwrap_err().code,"xtdb.expression/division-by-zero");
    let candidate = simple(int(1),vec![(divide(),int(1))],int(2));
    assert_eq!(run(&Expr::binary(B::Add,candidate,null())).unwrap_err().code,"xtdb.expression/division-by-zero");
}

#[test]
fn simple_case_operand_binding_removes_only_its_literal_temporal_coercion() {
    let day = value(V::DateDay(0));
    let text = value(V::Utf8("1970-01-01".into()));
    assert_eq!(run(&simple(text.clone(),vec![(day.clone(),int(1))],int(2))).unwrap(),V::I64(2));
    assert_eq!(run(&simple(day,vec![(text,int(1))],int(2))).unwrap(),V::I64(1));
    assert_eq!(run(&cast(simple(int(1),vec![(int(1),int(7))],int(8)),S::Utf8)).unwrap(),V::Utf8("7".into()));
}

#[test]
fn cancelled_simple_case_operand_releases_the_caller_scope() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(3),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let env = common::TestEnv::utc().with_effects(effects);
        let memory = MemoryBudget::new(8 << 20);
        {
            let scope = EvaluationScope::new(&memory).unwrap();
            let context = env.eval_with_scope(&scope);
            let expr = simple(call("sleep",vec![value(V::Duration { value: i64::MAX,unit: TimeUnit::Millisecond })]),vec![(int(1),int(1))],int(2));
            assert!(tokio::time::timeout(Duration::from_millis(1),evaluate_async(&expr,&Schema::default(),&[],&context)).await.is_err());
        }
        assert_eq!(memory.used_bytes(),0);
    });
}
