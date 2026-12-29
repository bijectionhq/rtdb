use crate::{decimal_storage::DecimalParameters, decimal_text::DecimalValue, logical::ScalarType, numeric_list_step, cell::Value};

#[cfg(feature = "arrow")]
mod packed;
#[cfg(feature = "arrow")]
pub use crate::cell::NumericList;
#[cfg(feature = "arrow")]
pub use packed::NumericSpan;
#[cfg(feature = "arrow")]
pub(crate) use packed::{
    NumericListBuilder, numeric_input, observed_numeric_type, observed_type_in, observed_union_type,
    pack, scalar_type, signed_layout, supported, supported_scalar,
};

/// A numeric component read directly from a primitive buffer or an active dense union leg.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum NumericCell {
    Null,
    I8(i8), I16(i16), I32(i32), I64(i64),
    U8(u8), U16(u16), U32(u32), U64(u64),
    F16(u16), F32(f32), F64(f64),
    Decimal([u8; 32], DecimalParameters),
}

impl NumericCell {
    pub fn from_value(value: &Value) -> Option<Self> {
        Self::from_signed_value(value)
            .or_else(|| Self::from_unsigned_value(value))
            .or_else(|| Self::from_float_or_decimal_value(value))
    }

    fn from_signed_value(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Null => Self::Null,
            Value::I8(v) => Self::I8(*v),
            Value::I16(v) => Self::I16(*v),
            Value::I32(v) => Self::I32(*v),
            Value::I64(v) => Self::I64(*v),
            _ => return None,
        })
    }

    fn from_unsigned_value(value: &Value) -> Option<Self> {
        Some(match value {
            Value::U8(v) => Self::U8(*v),
            Value::U16(v) => Self::U16(*v),
            Value::U32(v) => Self::U32(*v),
            Value::U64(v) => Self::U64(*v),
            _ => return None,
        })
    }

    fn from_float_or_decimal_value(value: &Value) -> Option<Self> {
        Some(match value {
            Value::F16(v) => Self::F16(*v),
            Value::F32(v) => Self::F32(*v),
            Value::F64(v) => Self::F64(*v),
            Value::Decimal(v) => {
                if !numeric_list_step::decimal_unscaled_len_valid(v.bit_width, v.unscaled.len()) { return None; }
                Self::Decimal(extend_coefficient(&v.unscaled), DecimalParameters { precision: v.precision, scale: v.scale, bit_width: v.bit_width })
            }
            _ => return None,
        })
    }

    pub fn into_value(self) -> Value {
        if let Some(value) = self.into_signed_value() { return value; }
        if let Some(value) = self.into_unsigned_value() { return value; }
        self.into_float_or_decimal_value()
    }

    fn into_signed_value(self) -> Option<Value> {
        Some(match self {
            Self::Null => Value::Null,
            Self::I8(v) => Value::I8(v),
            Self::I16(v) => Value::I16(v),
            Self::I32(v) => Value::I32(v),
            Self::I64(v) => Value::I64(v),
            _ => return None,
        })
    }

    fn into_unsigned_value(self) -> Option<Value> {
        Some(match self {
            Self::U8(v) => Value::U8(v),
            Self::U16(v) => Value::U16(v),
            Self::U32(v) => Value::U32(v),
            Self::U64(v) => Value::U64(v),
            _ => return None,
        })
    }

    #[allow(clippy::indexing_slicing, reason = "A decimal cell is 32, 64, 128 or 256 bits wide.")]
    fn into_float_or_decimal_value(self) -> Value {
        match self {
            Self::F16(v) => Value::F16(v),
            Self::F32(v) => Value::F32(v),
            Self::F64(v) => Value::F64(v),
            Self::Decimal(bytes, p) => {
                let start = match numeric_list_step::decimal_suffix_start(p.bit_width) {
                    Some(s) => s,
                    None => 0,
                };
                Value::Decimal(DecimalValue {
                    unscaled: bytes[start..].to_vec(), precision: p.precision, scale: p.scale, bit_width: p.bit_width,
                })
            }
            _ => Value::Null,
        }
    }

    pub fn signed(self) -> Self {
        match self {
            Self::U8(v) => Self::I8(v as i8), Self::U16(v) => Self::I16(v as i16),
            Self::U32(v) => Self::I32(v as i32), Self::U64(v) => Self::I64(v as i64),
            other => other,
        }
    }

    pub fn integer(self) -> Option<i128> {
        Some(match self {
            Self::I8(v) => v.into(), Self::I16(v) => v.into(), Self::I32(v) => v.into(), Self::I64(v) => v.into(),
            Self::U8(v) => v.into(), Self::U16(v) => v.into(), Self::U32(v) => v.into(), Self::U64(v) => v.into(),
            _ => return None,
        })
    }

    pub fn as_f64(self) -> Option<f64> {
        Some(match self {
            Self::Null => return None,
            Self::F16(v) => half::f16::from_bits(v).to_f64(),
            Self::F32(v) => f64::from(v),
            Self::F64(v) => v,
            Self::Decimal(bytes, p) => crate::decimal_float::decimal_bytes_to_f64(&bytes, p.scale),
            integer => integer.integer()? as f64,
        })
    }

    pub fn scalar_type(self) -> Option<ScalarType> {
        self.int_scalar_type().or_else(|| self.float_or_decimal_scalar_type())
    }

    fn int_scalar_type(self) -> Option<ScalarType> {
        Some(match self {
            Self::I8(..) => ScalarType::I8, Self::I16(..) => ScalarType::I16,
            Self::I32(..) => ScalarType::I32, Self::I64(..) => ScalarType::I64,
            Self::U8(..) => ScalarType::U8, Self::U16(..) => ScalarType::U16,
            Self::U32(..) => ScalarType::U32, Self::U64(..) => ScalarType::U64,
            _ => return None,
        })
    }

    fn float_or_decimal_scalar_type(self) -> Option<ScalarType> {
        Some(match self {
            Self::F16(..) => ScalarType::F16,
            Self::F32(..) => ScalarType::F32,
            Self::F64(..) => ScalarType::F64,
            Self::Decimal(_, p) => ScalarType::Decimal { precision: p.precision, scale: p.scale, bit_width: p.bit_width },
            _ => return None,
        })
    }
}

#[allow(clippy::indexing_slicing, reason = "Every caller passes 4, 8, 16 or 32 bytes.")]
fn extend_coefficient(bytes: &[u8]) -> [u8; 32] {
    let mut extended = [numeric_list_step::extend_sign_fill_byte(bytes[0]); 32];
    extended[32 - bytes.len()..].copy_from_slice(bytes);
    extended
}
