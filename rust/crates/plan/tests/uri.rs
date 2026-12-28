use rtdb_plan::Expr;
use rtdb_storage_encoding::logical::{LogicalType as L, ScalarType as S};

fn sig(name: &str, types: &[L]) -> rtdb_value::error::Result<L> {
    let args = types.iter().enumerate().map(|(index, data_type)| Expr::Parameter { index, data_type: data_type.clone() }).collect();
    Expr::call_named(name, args).map(|expr| expr.data_type())
}

#[test]
fn uri_extractors_accept_only_uri_legs_and_keep_nullable_result_types() {
    for name in ["uri_scheme","uri_user_info","uri_host","uri_port","uri_path","uri_query","uri_fragment"] {
        let output = L::Scalar(if name == "uri_port" { S::I32 } else { S::Utf8 }).maybe();
        assert_eq!(sig(name, &[L::Scalar(S::Uri)]).unwrap(),output);
        assert_eq!(sig(name, &[L::Scalar(S::Uri).maybe()]).unwrap(),output);
        assert_eq!(sig(name, &[L::Null]).unwrap(),L::Null);
        assert_eq!(sig(name, &[L::Nothing]).unwrap(),L::Nothing);
        assert_eq!(sig(&name.replace('_', "-"), &[L::Scalar(S::Uri)]).unwrap(),output);
        for ty in [L::Scalar(S::Utf8),L::Scalar(S::I64),L::Scalar(S::Uri).join(&L::Scalar(S::Utf8))] { assert!(sig(name, &[ty]).is_err()); }
        assert!(sig(name, &[]).is_err());
        assert!(sig(name, &[L::Null,L::Null]).is_err());
    }
}
