use rtdb_storage_encoding::ordered::StructFields;
use rtdb_plan::{BinaryOp, Expr, ScalarId, validate_equality_types};
use rtdb_storage_encoding::logical::{ListKind, LogicalType as L, ScalarType as S};

fn set() -> L { L::List { kind: ListKind::Set, element: Box::new(L::Scalar(S::I64)) } }
fn record(name: &str, value: L) -> L { L::Struct(StructFields::from([(name.into(),value)])) }

#[test]
fn set_equality_admits_all_nested_declared_pairs_before_values_are_available() {
    let set = set();
    for (left,right) in [
        (set.clone(),set.clone()),
        (set.clone().maybe(),set.clone()),
        (set.join(&L::Scalar(S::I64)),set.clone()),
        (L::list(set.clone()),L::list(set.clone())),
        (record("a",L::list(set.clone())),record("a",L::list(set.clone()))),
    ] {
        assert_eq!(validate_equality_types(&left,&right).unwrap_err().code.name,"rtdb.lang/set-equality");
        for op in [BinaryOp::Eq,BinaryOp::NotEq,BinaryOp::IsDistinctFrom,BinaryOp::IsNotDistinctFrom] {
            let expression = Expr::binary(op,Expr::Parameter { index: 0,data_type: left.clone() },Expr::Parameter { index: 1,data_type: right.clone() });
            assert!(expression.validate_columns(&Default::default()).is_err());
        }
        let args = vec![Expr::Parameter { index: 0, data_type: left.clone() }, Expr::Parameter { index: 1, data_type: right.clone() }];
        for name in ["null_eq","distinct_from","nullif"] { assert!(Expr::call_named(name, args.clone()).is_err()); }
    }
    for (left,right) in [(L::Null,set.clone()),(set.clone(),L::Scalar(S::I64)),(L::list(L::Nothing),L::list(set.clone())),(record("a",set.clone()),record("b",set.clone()))] {
        validate_equality_types(&left,&right).unwrap();
    }
    for same in [ScalarId::StrictEq, ScalarId::SameValue] {
        Expr::call(same, vec![Expr::Parameter { index: 0, data_type: set.clone() }, Expr::Parameter { index: 1, data_type: set.clone() }]).unwrap();
    }
}
