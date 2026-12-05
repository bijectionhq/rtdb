use rtdb_value::logical::{LogicalType as L, ScalarType as S};

#[test]
fn unregistered_generic_names_have_only_strict_null_or_unbound_specializations() {
    for name in ["trunc","atan2","degrees","radians","uuid","uri","substr","char_length","bit_length","boolean?","number?","integer?","float?","string?","keyword?","uuid?","list?","set?","map?","unregistered_fn"] {
        assert_eq!(rtdb_plan::FunctionId::from(name).signature(&[L::Scalar(S::I64)]).unwrap_err().code,"xtdb.expression/function-type-mismatch","{name}");
        assert_eq!(rtdb_plan::FunctionId::from(name).signature(&[L::Scalar(S::I64).maybe()]).unwrap_err().code,"xtdb.expression/function-type-mismatch","{name}");
        assert_eq!(rtdb_plan::FunctionId::from(name).signature(&[L::Null]).unwrap(),L::Null,"{name}");
        assert_eq!(rtdb_plan::FunctionId::from(name).signature(&[L::Scalar(S::I64),L::Null]).unwrap(),L::Null,"{name}");
        assert_eq!(rtdb_plan::FunctionId::from(name).signature(&[L::Nothing]).unwrap(),L::Nothing,"{name}");
        assert_eq!(rtdb_plan::FunctionId::from(name).signature(&[]).unwrap_err().code,"xtdb.expression/function-type-mismatch","{name}");
    }
    assert_eq!(rtdb_plan::BuiltinFunction::CharacterLength.signature(&[L::Scalar(S::Utf8)]).unwrap(),L::Scalar(S::I32));
}
