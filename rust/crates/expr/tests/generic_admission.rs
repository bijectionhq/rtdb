mod common;

use rtdb_expr::{evaluate,evaluate_async,scalar_call};
use rtdb_plan::{BinaryOp as B,Expr,Schema};
use rtdb_value::{error::Result, logical::TimeUnit, value::Value as V};

fn int(value: i64) -> Expr { Expr::Literal(V::I64(value)) }
fn null() -> Expr { Expr::Literal(V::Null) }
fn divide() -> Expr { Expr::binary(B::Divide,int(1),int(0)) }
fn call(name: &str,args: Vec<Expr>) -> Expr { let return_type = rtdb_plan::FunctionId::from(name).signature_with_args(&args).unwrap();Expr::Call { name: name.into(),args,return_type } }
fn run(expr: &Expr) -> Result<V> { evaluate(expr,&Schema::default(),&[],&common::TestEnv::utc().eval()) }

#[test]
fn unregistered_call_null_specializations_keep_control_selection_and_discard_payloads() {
    let env = common::TestEnv::utc();
    let control = Expr::Case { branches: vec![(Expr::binary(B::Eq,divide(),int(0)),int(1))],otherwise: Box::new(int(2)) };
    for name in ["trunc","uuid","uri","substr","char_length","bit_length","list?","number?","unregistered_fn"] {
        assert_eq!(run(&call(name,vec![divide(),null()])).unwrap(),V::Null,"{name}");
        assert_eq!(run(&call(name,vec![null(),control.clone()])).unwrap(),V::Null,"{name}");
        assert_eq!(run(&call(name,vec![control.clone(),null()])).unwrap_err().code,"xtdb.expression/division-by-zero","{name}");
        assert_eq!(scalar_call(name,&[V::Null],&env.eval()).unwrap(),V::Null,"{name}");
        assert_eq!(scalar_call(name,&[V::I64(1)],&env.eval()).unwrap_err().code,"xtdb.expression/function-type-mismatch","{name}");
    }
}

#[test]
fn unregistered_null_call_discards_sleep_payloads() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let env = common::TestEnv::utc().with_effects(effects.clone());
        let sleep = call("sleep",vec![Expr::Literal(V::Duration { value: 5,unit: TimeUnit::Millisecond })]);
        let start = effects.monotonic().now();
        assert_eq!(evaluate_async(&call("list?",vec![sleep]),&Schema::default(),&[],&env.eval()).await.unwrap(),V::Null);
        assert_eq!(effects.monotonic().now(),start);
    });
}
