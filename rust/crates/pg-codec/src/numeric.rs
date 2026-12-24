use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, Decimal256Array};
use arrow_buffer::i256;
use arrow_schema::Field;
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;
use rtdb_value::{decimal_text::DecimalValue, logical::{LogicalType, ScalarType}, error::Result, value::Value};

use crate::errors::{invalid, numeric_overflow};

pub(crate) struct Numeric {
    scale: i32,
    coefficient: Coefficient,
}

enum Coefficient {
    Narrow(i128),
    Wide(i256),
}

/// The most significant digits that the value writer holds.
const MAX_DIGITS: usize = 64;
const TOO_PRECISE: &str = "Decimal exceeds the pinned value writer precision";

pub(crate) fn parse(text: &str) -> Result<Numeric> {
    let spelling = rtdb_value::decimal_text::decimal_spelling(text).map_err(invalid)?;
    let digits = spelling.ascii().bytes().take_while(|byte| !matches!(byte, b'e' | b'E')).filter(u8::is_ascii_digit);
    // The time to read a coefficient grows with the square of its digits, so one that no value holds is not read.
    if digits.skip_while(|digit| *digit == b'0').count() > MAX_DIGITS {
        return Err(invalid(TOO_PRECISE));
    }
    let decimal = rtdb_value::decimal_text::parse_decimal(spelling.ascii()).map_err(invalid)?;
    let (coefficient, scale) = decimal.into_bigint_and_scale();
    Numeric::new(coefficient, i32::try_from(scale).map_err(invalid)?)
}

impl Numeric {
    pub(crate) fn new(coefficient: BigInt, scale: i32) -> Result<Self> {
        let narrow_limit = 10i128.pow(32);
        if let Some(value) = coefficient.to_i128() && value.unsigned_abs() < narrow_limit as u128 {
            return Ok(Self { scale, coefficient: Coefficient::Narrow(value) });
        }
        if coefficient.bits() >= 256 {
            return Err(invalid(TOO_PRECISE));
        }
        let mut limbs = coefficient.iter_u64_digits().map(u128::from);
        let mut pair = || limbs.next().unwrap_or_default() | (limbs.next().unwrap_or_default() << 64);
        let magnitude = i256::from_parts(pair(), pair() as i128);
        let narrow_limit = i256::from_i128(narrow_limit);
        let wide_limit = narrow_limit
            .checked_mul(narrow_limit)
            .ok_or_else(|| numeric_overflow("Decimal precision limit overflow"))?;
        if magnitude >= wide_limit {
            return Err(invalid(TOO_PRECISE));
        }
        let value = if coefficient.sign() == Sign::Minus {
            magnitude
                .checked_neg()
                .ok_or_else(|| numeric_overflow("Decimal negation overflow"))?
        } else {
            magnitude
        };
        let coefficient = Coefficient::Wide(value);
        Ok(Self { scale, coefficient })
    }

    fn layout(&self) -> (i32, u16) {
        match self.coefficient {
            Coefficient::Narrow(_) => (32, 128),
            Coefficient::Wide(_) => (64, 256),
        }
    }

    pub(crate) fn into_value(self) -> Result<Value> {
        Ok(Value::Decimal(self.into_decimal()?))
    }

    pub(crate) fn into_decimal(self) -> Result<DecimalValue> {
        let (precision, width) = self.layout();
        let bytes = match self.coefficient {
            Coefficient::Narrow(value) => value.to_be_bytes().to_vec(),
            Coefficient::Wide(value) => value.to_be_bytes().to_vec(),
        };
        DecimalValue::new(bytes, precision, self.scale, width)
    }

    pub(crate) fn into_arrow(self, name: &str) -> Result<(Field, ArrayRef)> {
        let (precision, bit_width) = self.layout();
        let field = rtdb_columnar::to_field(name, &LogicalType::Scalar(ScalarType::Decimal { precision, scale: self.scale, bit_width }))?;
        let array: ArrayRef = match self.coefficient {
            Coefficient::Narrow(value) => Arc::new(Decimal128Array::new(vec![value].into(), None).with_data_type(field.data_type().clone())),
            Coefficient::Wide(value) => Arc::new(Decimal256Array::new(vec![value].into(), None).with_data_type(field.data_type().clone())),
        };
        Ok((field, array))
    }
}
