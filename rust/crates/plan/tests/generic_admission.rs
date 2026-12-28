use rtdb_plan::{Expr, ScalarId};
use rtdb_storage_encoding::logical::{LogicalType as L, ScalarType as S};

fn sig_named(name: &str, types: &[L]) -> rtdb_value::error::Result<L> {
    let args = types.iter().enumerate().map(|(index, data_type)| Expr::Parameter { index, data_type: data_type.clone() }).collect();
    Expr::call_named(name, args).map(|expr| expr.data_type())
}

#[test]
fn unknown_names_are_rejected_and_registered_callables_resolve_via_catalog() {
    for name in ["trunc","atan2","degrees","radians","uuid","uri","bit_length","unregistered_fn"] {
        assert_eq!(sig_named(name, &[L::Scalar(S::I64)]).unwrap_err().code.name, "rtdb.lang/unknown-function", "{name}");
        assert_eq!(sig_named(name, &[L::Null]).unwrap_err().code.name, "rtdb.lang/unknown-function", "{name}");
    }
    for name in ["boolean?", "number?", "integer?", "float?", "string?", "keyword?", "uuid?", "list?", "set?", "map?"] {
        for ty in [L::Scalar(S::I64), L::Null] {
            assert_eq!(sig_named(name, &[ty]).unwrap(), L::Scalar(S::Bool), "{name}");
        }
    }
    assert_eq!(sig_named("length", &[L::Scalar(S::Utf8)]).unwrap(), L::Scalar(S::I32));
    let len = Expr::call(ScalarId::Length, vec![Expr::Parameter { index: 0, data_type: L::Scalar(S::Utf8) }]).unwrap();
    assert_eq!(len.data_type(), L::Scalar(S::I32));
}
