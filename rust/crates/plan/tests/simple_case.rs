use rtdb_plan::{Expr, ScalarId};
use rtdb_storage_encoding::{logical::{ListKind, LogicalType as L, ScalarType as S, TimeUnit}, value::Value as V};

#[test]
fn simple_case_traverses_the_operand_and_every_candidate_and_result() {
    let sleep_args = vec![Expr::Literal(V::Duration { value: 1,unit: TimeUnit::Millisecond })];
    assert_eq!(Expr::call(ScalarId::Sleep, sleep_args).unwrap_err().code.name, "rtdb.plan/effect-in-expression");
    let random = Expr::call(ScalarId::Random, vec![]).unwrap();
    let expression = Expr::SimpleCase {
        operand: Box::new(Expr::Parameter { index: 0,data_type: L::Scalar(S::I64) }),
        branches: vec![(Expr::Parameter { index: 2,data_type: L::Scalar(S::I64) },random)],
        otherwise: Box::new(Expr::Parameter { index: 4,data_type: L::Scalar(S::F64) }),
    };
    assert_eq!(expression.parameter_count(),5);
    assert!(expression.volatility().is_volatile());
    assert_eq!(expression.data_type(),L::Scalar(S::F64));
    let decoded: Expr = serde_json::from_slice(&serde_json::to_vec(&expression).unwrap()).unwrap();
    assert_eq!(decoded,expression);
}

#[test]
fn simple_case_admits_every_declared_equality_pair_before_selection() {
    let set = L::List { kind: ListKind::Set,element: Box::new(L::Nothing) };
    let expression = Expr::SimpleCase {
        operand: Box::new(Expr::Parameter { index: 0,data_type: set.clone() }),
        branches: vec![(Expr::Literal(V::I64(1)),Expr::Literal(V::I64(1))),(Expr::Parameter { index: 1,data_type: set },Expr::Literal(V::I64(2)))],
        otherwise: Box::new(Expr::Literal(V::I64(3))),
    };
    assert_eq!(expression.validate_columns(&Default::default()).unwrap_err().code.name,"rtdb.lang/set-equality");
}
