mod common;

use rtdb_expr::{scalar_call};
use rtdb_value::{logical::{LogicalType as L, ScalarType as S}, value::Value as V};

#[test]
fn postgres_description_and_access_method_property_functions_return_null() {
    for args in [vec![V::I64(12345), V::I64(1)], vec![V::Oid(12345), V::I16(1)], vec![V::Null, V::Null]] {
        assert_eq!(rtdb_plan::BuiltinFunction::ColDescription.signature(&args.iter().map(V::logical_type).collect::<Vec<_>>()).unwrap(), L::Null);
        assert_eq!(scalar_call("col_description", &args, &common::TestEnv::utc().eval()).unwrap(), V::Null);
    }
    assert_eq!(scalar_call("pg_indexam_has_property", &[V::I32(403), V::Utf8("can_order".into())], &common::TestEnv::utc().eval()).unwrap(), V::Null);
    for (name, types) in [
        ("col_description", vec![L::Scalar(S::Utf8), L::Scalar(S::I64)]),
        ("col_description", vec![L::Scalar(S::I64), L::Scalar(S::F64)]),
        ("pg_indexam_has_property", vec![L::Scalar(S::Oid), L::Scalar(S::Utf8)]),
        ("pg_indexam_has_property", vec![L::Scalar(S::I64), L::Scalar(S::I64)]),
    ] { assert_eq!(rtdb_plan::FunctionId::from(name).signature(&types).unwrap_err().code, "xtdb.expression/function-type-mismatch"); }
    assert_eq!(rtdb_plan::BuiltinFunction::ColDescription.signature(&[L::Scalar(S::I64)]).unwrap_err().code, "xtdb/invalid-function-arity");
}
