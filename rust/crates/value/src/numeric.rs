use crate::{error::{Anomaly, Result}, numeric_list::NumericCell, logical::ScalarType, value::Value};

pub fn integer(value: &Value) -> Option<i128> {
    match value {
        Value::I8(v) => Some((*v).into()), Value::I16(v) => Some((*v).into()),
        Value::I32(v) => Some((*v).into()), Value::I64(v) => Some((*v).into()),
        Value::U8(v) => Some((*v).into()), Value::U16(v) => Some((*v).into()),
        Value::U32(v) => Some((*v).into()), Value::U64(v) => Some((*v).into()),
        _ => None,
    }
}

pub fn number(value: &Value) -> Option<f64> {
    if let Some(value) = integer(value) { return Some(value as f64); }
    match value {
        Value::F16(bits) => Some(half::f16::from_bits(*bits).to_f64()),
        Value::F32(v) => Some(f64::from(*v)), Value::F64(v) => Some(*v),
        Value::Decimal(value) => Some(crate::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale)),
        _ => None,
    }
}

pub fn integer_value(value: i128, ty: &ScalarType) -> Result<Value> {
    integer_cell(value, ty).map(NumericCell::into_value)
}

pub fn floating_value(value: f64, ty: &ScalarType) -> Value {
    floating_cell(value, ty).into_value()
}

pub fn floating_cell(value: f64, ty: &ScalarType) -> NumericCell {
    match ty { ScalarType::F16 => NumericCell::F16(half::f16::from_f64(value).to_bits()), ScalarType::F32 => NumericCell::F32(value as f32), _ => NumericCell::F64(value) }
}

pub fn integer_cell(value: i128, ty: &ScalarType) -> Result<NumericCell> {
    use NumericCell as N;
    use ScalarType as S;
    macro_rules! checked {
        ($ty:ty, $variant:ident) => { <$ty>::try_from(value).map(N::$variant).map_err(|_| overflow()) };
    }
    match ty {
        S::I8 => checked!(i8, I8), S::I16 => checked!(i16, I16), S::I32 => checked!(i32, I32), S::I64 => checked!(i64, I64),
        S::U8 => checked!(u8, U8), S::U16 => checked!(u16, U16), S::U32 => checked!(u32, U32), S::U64 => checked!(u64, U64),
        _ => Err(crate::type_edn::function_type_mismatch("integer conversion", &[])),
    }
}

fn overflow() -> Anomaly { Anomaly::incorrect("xtdb.expression/overflow-error", "data exception - overflow error") }
