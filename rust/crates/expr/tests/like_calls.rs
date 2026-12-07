mod common;

use rtdb_budget::memory::MemoryBudget;
use {rtdb_expr::{EvalContext, evaluate, evaluate_async, scalar_call}, rtdb_budget::allocation::AllocationScope as EvaluationScope};
use rtdb_plan::{BinaryOp as B,CastTarget,Expr,Schema};
use rtdb_value::{logical::{LogicalType as L, ScalarType as S}, value::Value as V};

fn text(value: &str) -> V { V::Utf8(value.into()) }
fn call(name: &str,args: Vec<Expr>) -> Expr {
    let return_type = rtdb_plan::FunctionId::from(name).signature(&args.iter().map(Expr::data_type).collect::<Vec<_>>()).unwrap();
    Expr::Call { name: name.into(),args,return_type }
}
fn cast(value: Expr,ty: S) -> Expr { Expr::Cast { expr: Box::new(value),target: CastTarget::fixed(L::Scalar(ty)) } }

#[test]
fn like_calls_use_java_unicode_case_line_terminators_and_binary_hex_wildcards() {
    for (name,value,pattern,expected) in [
        ("like",text("a.b"),text("a.b"),true),("like",text("axb"),text("a.b"),false),
        ("like",text("\\Qx\\E"),text("\\Qx\\E"),true),
        ("like",text("😀"),text("_"),true),("like",text(""),text("%"),true),
        ("ilike",text("ı"),text("I"),true),("ilike",text("İ"),text("i"),true),
        ("ilike",text("K"),text("k"),true),("like",text("I"),text("i"),false),
        ("like",V::Binary(vec![0,1,2]),V::Binary(vec![0,b'%',2]),true),
        ("like",V::FixedSizeBinary(vec![0,1]),V::Binary(vec![b'_',1]),true),
        ("like",V::Binary(vec![15]),V::Binary(vec![2,95]),true),
    ] { assert_eq!(scalar_call(name,&[value,pattern],&common::TestEnv::utc().eval()).unwrap(),V::Bool(expected)); }
    for terminator in ['\n','\r','\u{85}','\u{2028}','\u{2029}'] {
        for pattern in ["_","%"] { assert_eq!(scalar_call("like",&[text(&terminator.to_string()),text(pattern)],&common::TestEnv::utc().eval()).unwrap(),V::Bool(false)); }
    }
    for args in [vec![V::Bool(true),text("%")],vec![text("x"),V::Binary(vec![b'%'])]] { assert!(scalar_call("like",&args,&common::TestEnv::utc().eval()).is_err()); }
    assert!(scalar_call("ilike",&[V::Binary(vec![]),V::Binary(vec![])],&common::TestEnv::utc().eval()).is_err());
    for name in ["like","ilike"] {
        for args in [vec![],vec![V::Null],vec![V::Null,V::Null,V::Null]] { assert!(scalar_call(name,&args,&common::TestEnv::utc().eval()).is_err()); }
        assert_eq!(scalar_call(name,&[V::Null,V::Bool(true)],&common::TestEnv::utc().eval()).unwrap(),V::Null);
    }
}

#[tokio::test]
async fn like_selects_controls_before_payloads_and_demands_dynamic_patterns_before_sources() {
    let fail = cast(Expr::binary(B::Divide,Expr::Literal(V::I64(1)),Expr::Literal(V::I64(0))),S::Utf8);
    for name in ["like","ilike"] {
        let expression = call(name,vec![fail.clone(),Expr::Literal(V::Null)]);
        assert_eq!(evaluate(&expression,&Schema::default(),&[],&common::TestEnv::utc().eval()).unwrap(),V::Null);
        assert_eq!(evaluate_async(&expression,&Schema::default(),&[],&common::TestEnv::utc().eval()).await.unwrap(),V::Null);
        let boxed = Expr::Case { branches: vec![(Expr::Literal(V::Bool(true)),fail.clone())],otherwise: Box::new(Expr::Literal(V::Null)) };
        assert_eq!(evaluate_async(&call(name,vec![boxed,Expr::Literal(V::Null)]),&Schema::default(),&[],&common::TestEnv::utc().eval()).await.unwrap_err().code,"xtdb.expression/division-by-zero");
        let bad_pattern = cast(cast(Expr::Literal(text("bad integer")),S::I64),S::Utf8);
        assert_eq!(evaluate_async(&call(name,vec![fail.clone(),bad_pattern]),&Schema::default(),&[],&common::TestEnv::utc().eval()).await.unwrap_err().code,"xtdb.expression/number-format-error");
    }
    let expression = Expr::Like { expr: Box::new(fail),pattern: Box::new(Expr::Literal(V::Null)),escape: None,case_insensitive: false,negated: false };
    assert_eq!(expression.data_type(),L::Null);
    assert_eq!(evaluate_async(&expression,&Schema::default(),&[],&common::TestEnv::utc().eval()).await.unwrap(),V::Null);
}

#[test]
fn like_matcher_charges_its_scope_and_releases_with_it() {
    let memory = MemoryBudget::new(1 << 20);
    let scope = EvaluationScope::new(&memory).unwrap();
    let _test_env = common::TestEnv::utc();
    let context = _test_env.eval_with_scope(&scope);
    assert_eq!(scalar_call("like",&[text("a"),text("%")],&context).unwrap(),V::Bool(true));
    let pattern = "%_".repeat(2000);
    assert_eq!(scalar_call("like",&[text(&"x".repeat(1999)),text(&pattern)],&context).unwrap(),V::Bool(false));
    assert_eq!(scalar_call("like",&[text(&"x".repeat(2000)),text(&pattern)],&context).unwrap(),V::Bool(true));
    drop(scope);assert_eq!(memory.used_bytes(),0);
}

#[test]
fn repeated_like_calls_in_one_scope_release_each_patterns_charges() {
    let memory = MemoryBudget::new(256 << 20);
    let scope = EvaluationScope::new(&memory).unwrap();
    let _test_env = common::TestEnv::utc();
    let context = _test_env.eval_with_scope(&scope);
    let pattern = "x%_".repeat(20);
    for row in 0..32 {
        let value = text(&format!("{row}"));
        assert_eq!(scalar_call("like",&[value,text(&pattern)],&context).unwrap(),V::Bool(false));
    }
    assert!(memory.used_bytes() < 1 << 20, "retained {} bytes", memory.used_bytes());
}

#[tokio::test]
async fn repeated_like_expressions_in_one_scope_release_each_patterns_charges() {
    let memory = MemoryBudget::new(256 << 20);
    let scope = EvaluationScope::new(&memory).unwrap();
    let _test_env = common::TestEnv::utc();
    let context = _test_env.eval_with_scope(&scope);
    let pattern = "x%_".repeat(20);
    for row in 0..32 {
        let value = Expr::Literal(text(&format!("{row}")));
        for expression in [
            Expr::Like { expr: Box::new(value.clone()), pattern: Box::new(Expr::Literal(text(&pattern))), escape: None, case_insensitive: false, negated: false },
            call("like", vec![value, Expr::Literal(text(&pattern))]),
        ] {
            assert_eq!(evaluate_async(&expression,&Schema::default(),&[],&context).await.unwrap(),V::Bool(false));
        }
    }
    assert!(memory.used_bytes() < 16 << 20, "retained {} bytes", memory.used_bytes());
}
