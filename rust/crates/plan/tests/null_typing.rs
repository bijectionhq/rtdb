use rtdb_plan::{BinaryOp as B, Expr, UnaryOp as U};
use rtdb_storage_encoding::pg_type::PgType;
use rtdb_storage_encoding::{logical::{LogicalType as L, ScalarType as S}, value::Value as V};

#[test]
fn strict_comparisons_and_not_with_pure_null_report_null_type_and_text_oid() {
    let null = Expr::Literal(V::Null);
    let one = Expr::Literal(V::I64(1));
    let nullable_bool = Expr::Parameter { index: 0, data_type: L::Scalar(S::Bool).maybe() };
    let nullable_int = Expr::Parameter { index: 0, data_type: L::Scalar(S::I64).maybe() };

    for expression in [
        Expr::unary(U::Not, null.clone()),
        Expr::binary(B::Eq, null.clone(), null.clone()),
        Expr::binary(B::Eq, null.clone(), one.clone()),
        Expr::binary(B::NotEq, one.clone(), null.clone()),
        Expr::binary(B::Lt, null.clone(), one.clone()),
        Expr::binary(B::LtEq, one.clone(), null.clone()),
        Expr::binary(B::Gt, null.clone(), one.clone()),
        Expr::binary(B::GtEq, one.clone(), null.clone()),
    ] {
        assert_eq!(expression.data_type(), L::Null, "{expression:?}");
        assert_eq!(PgType::from_logical(&expression.data_type()).unwrap().descriptor().oid, 25, "{expression:?}");
    }

    assert_eq!(Expr::unary(U::Not, nullable_bool).data_type(), L::Scalar(S::Bool).maybe());
    assert_eq!(Expr::binary(B::Eq, nullable_int.clone(), one.clone()).data_type(), L::Scalar(S::Bool).maybe());
    assert_eq!(Expr::binary(B::Lt, nullable_int, one.clone()).data_type(), L::Scalar(S::Bool).maybe());
    assert_eq!(Expr::binary(B::And, null.clone(), Expr::Literal(V::Bool(true))).data_type(), L::Scalar(S::Bool).maybe());
    assert_eq!(Expr::binary(B::Or, null.clone(), Expr::Literal(V::Bool(false))).data_type(), L::Scalar(S::Bool).maybe());
    assert_eq!(Expr::binary(B::IsDistinctFrom, null.clone(), null.clone()).data_type(), L::Scalar(S::Bool));
    assert_eq!(Expr::binary(B::IsNotDistinctFrom, null, one).data_type(), L::Scalar(S::Bool));
}

#[test]
fn strict_scalar_functions_with_pure_null_report_null_type_and_text_oid() {
    let int = L::Scalar(S::I64);
    let maybe_int = int.clone().maybe();

    let sig_named = |name: &str, types: &[L]| -> L {
        let args = types.iter().enumerate().map(|(index, data_type)| Expr::Parameter { index, data_type: data_type.clone() }).collect();
        Expr::call_named(name, args).unwrap().data_type()
    };
    let sig_id = |id: rtdb_plan::ScalarId, types: &[L]| -> L {
        let args = types.iter().enumerate().map(|(index, data_type)| Expr::Parameter { index, data_type: data_type.clone() }).collect();
        Expr::call(id, args).unwrap().data_type()
    };
    for (name, args) in [
        ("least", vec![L::Null, L::Null]),
        ("greatest", vec![L::Null, L::Null]),
        ("length", vec![L::Null]),
        ("cardinality", vec![L::Null]),
        ("floor", vec![L::Null]),
        ("ceil", vec![L::Null]),
        ("ceiling", vec![L::Null]),
        ("round", vec![L::Null]),
        ("round", vec![int.clone(), L::Null]),
        ("round", vec![L::Scalar(S::I8), L::Null]),
        ("round", vec![L::Scalar(S::F64), L::Null]),
        ("power", vec![int.clone(), L::Null]),
        ("log", vec![int.clone(), L::Null]),
        ("sqrt", vec![L::Null]),
        ("exp", vec![L::Null]),
        ("ln", vec![L::Null]),
        ("sin", vec![L::Null]),
        ("keyword", vec![L::Null]),
        ("namespace", vec![L::Null]),
        ("local_name", vec![L::Null]),
    ] {
        let ty = sig_named(name, &args);
        assert_eq!(ty, L::Null, "{name}({args:?})");
        assert_eq!(PgType::from_logical(&ty).unwrap().descriptor().oid, 25, "{name}({args:?})");
    }

    assert_eq!(sig_id(rtdb_plan::ScalarId::Least, &[int.clone(), maybe_int.clone(), int.clone()]), maybe_int);
    assert_eq!(PgType::from_logical(&sig_id(rtdb_plan::ScalarId::Least, &[int.clone(), maybe_int, int.clone()])).unwrap().descriptor().oid, 20);
    // LEAST and GREATEST skip a NULL, so it does not decide their type.
    for name in ["least", "greatest"] { assert_eq!(sig_named(name, &[int.clone(), L::Null, int.clone()]), int.clone().maybe(), "{name}"); }
    assert_eq!(sig_id(rtdb_plan::ScalarId::Nullif, &[int.clone(), L::Null]), int.clone().maybe());
    assert_eq!(sig_id(rtdb_plan::ScalarId::Nullif, &[L::Null, int]), L::Null);
    assert_eq!(Expr::call(rtdb_plan::ScalarId::Round, vec![Expr::Literal(V::I64(1)), Expr::Literal(V::Null)]).unwrap().data_type(), L::Null);
    assert_eq!(Expr::call(rtdb_plan::ScalarId::Round, vec![Expr::Literal(V::F64(1.5)), Expr::Literal(V::Null)]).unwrap().data_type(), L::Null);
    assert_eq!(Expr::call(rtdb_plan::ScalarId::Round, vec![Expr::Literal(V::Null), Expr::Literal(V::I64(2))]).unwrap().data_type(), L::Null);
}

#[test]
fn coalesce_only_joins_reachable_result_types() {
    let narrow = L::Scalar(S::I32);
    let wide = L::Scalar(S::I64);
    let input = |ty| Expr::Parameter { index: 0, data_type: ty };
    let fallback = Expr::Literal(V::I64(1));
    for (args, expected) in [
        (vec![Expr::Literal(V::I32(85)), fallback.clone()], narrow.clone()),
        (vec![input(narrow.clone().maybe()), fallback.clone()], narrow.join(&wide)),
        (vec![Expr::Literal(V::Null), fallback.clone()], wide.clone()),
        (vec![input(narrow.clone().maybe()), Expr::Literal(V::Null)], narrow.clone().maybe()),
        (vec![input(L::Nothing), fallback], wide),
        (vec![Expr::Literal(V::Null)], L::Null),
    ] {
        assert_eq!(Expr::Coalesce(args.clone()).data_type(), expected);
        assert_eq!(Expr::call_named("coalesce", args).unwrap().data_type(), expected);
    }
}
