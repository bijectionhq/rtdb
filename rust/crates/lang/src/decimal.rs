//! Exact decimal conversions, arithmetic and aggregate coefficients.

use num_bigint::BigUint;
use num_traits::Zero;
use rtdb_scalar::{
    arithmetic::Arithmetic,
    decimal_row::{self, DecimalFault, Exact, Parts, Toward},
    decimal_shape::DecimalShape,
    wide::Wide,
};
use rtdb_storage_encoding::{
    decimal_text::{DecimalValue, decimal_spelling},
    logical::ScalarType,
    value::Value,
};
use rtdb_value::error::{Anomaly, Result};

use crate::{decimal_bytes, decimal_digits, errors::arithmetic_overflow as overflow, value_ops_step};

/// The decimal with the opposite sign, or without its sign, at the same precision and scale.
pub(crate) fn decimal_sign(value: &DecimalValue, absolute: bool) -> Result<DecimalValue> {
    let shape = DecimalShape { precision: value.precision, scale: value.scale, bit_width: value.bit_width };
    // A stored coefficient can have more digits than its type says, so only the width limits it. 78 digits are past each.
    let width = DecimalShape { precision: 78, ..shape };
    decimal_of(decimal_row::sign_changed(limbs(&value.unscaled)?, absolute, width).ok_or_else(overflow)?, shape)
}

/// The whole number beside a decimal, with its precision and at [`decimal_row::whole_scale`]. No decimal is refused.
pub(crate) fn decimal_whole(value: &DecimalValue, to: Toward) -> Result<DecimalValue> {
    let limbs = limbs(&value.unscaled)?;
    let (quotient, rest) = divided(decimal_row::whole_parts(limbs, value.scale));
    let whole = decimal_row::whole_of(limbs, value.scale, to, &quotient, &rest).ok_or_else(no_division)?;
    let scale = decimal_row::whole_scale(value.scale);
    decimal_of(whole, DecimalShape { precision: value.precision, scale, bit_width: value.bit_width })
}

fn no_division() -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_DIVISION, "A decimal division gave no quotient") }

/// The coefficient in two's complement bytes at `scale`, as a decimal of this type, or an overflow where the type does not
/// hold it.
pub(crate) fn decimal_at(unscaled: &[u8], scale: i32, shape: DecimalShape) -> Result<DecimalValue> {
    let number = Exact { limbs: limbs(unscaled)?, scale };
    let (quotient, rest) = divided(decimal_row::quotient_parts(number, decimal_row::one(), shape.scale));
    decimal_of(decimal_row::rescaled(number, shape, &quotient, &rest).map_err(refused)?, shape)
}

/// The number that a decimal text writes, as a decimal of this type, or an overflow where the type does not hold it.
pub(crate) fn decimal_from_text(text: &str, shape: DecimalShape) -> Result<DecimalValue> {
    let spelling = decimal_spelling(text)?;
    let limbs = decimal_digits::coefficient_of(spelling.ascii().as_bytes(), spelling.scale(), shape);
    decimal_of(limbs.ok_or_else(overflow)?, shape)
}

fn refused(fault: DecimalFault) -> Anomaly {
    match fault {
        DecimalFault::ByZero => Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "data exception - division by zero"),
        DecimalFault::Overflow => overflow(),
        DecimalFault::NoDivision => no_division(),
    }
}

/// `+ - * / %` over exact numbers, as the decimal `gives`. A result with more digits than its precision is an overflow.
pub(crate) fn decimal_arithmetic(op: Arithmetic, left: &Value, right: &Value, gives: &ScalarType) -> Result<Value> {
    let (ScalarType::Decimal { precision, scale, bit_width }, Some(left), Some(right)) = (gives, exact(left)?, exact(right)?) else {
        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Decimal arithmetic takes exact numbers"));
    };
    let shape = DecimalShape { precision: *precision, scale: *scale, bit_width: *bit_width };
    let result = decimal_operation(op, left, right, shape);
    decimal_of(result.map_err(refused)?, shape).map(Value::Decimal)
}

/// Quotient and rest of the two numbers. Nothing here is under contract: `decimal_row` tests the answer before it uses it.
fn divided(parts: Parts) -> (Wide, Wide) {
    let none = ([0; 10], [0; 10]);
    let Parts::Both { dividend, divisor } = parts else { return none; };
    let number = |limbs: Wide| BigUint::from_slice(&limbs.iter().flat_map(|limb| [*limb as u32, (*limb >> 32) as u32]).collect::<Vec<_>>());
    let (dividend, divisor) = (number(dividend), number(divisor));
    if divisor.is_zero() { return none; }
    let wide = |number: BigUint| {
        let mut out = [0; 10];
        for (limb, digit) in out.iter_mut().zip(number.iter_u64_digits()) { *limb = digit; }
        out
    };
    (wide(&dividend / &divisor), wide(&dividend % &divisor))
}

/// The decimal of this type with the coefficient that the limbs spell, or an overflow where its width does not hold it.
fn decimal_of(limbs: [u64; 4], shape: DecimalShape) -> Result<DecimalValue> {
    let bytes = decimal_bytes::bytes_of(limbs, shape.bit_width).ok_or_else(overflow)?;
    DecimalValue::new(bytes, shape.precision, shape.scale, shape.bit_width)
}

/// What a decimal adds to a sum at `scale`: its coefficient there, in 256 bits of two's complement, the lowest limb
/// first. One that needs more bits is an overflow by itself, whatever stands beside it.
pub fn decimal_term(input: &DecimalValue, scale: i32) -> Result<[u64; 4]> {
    if !value_ops_step::decimal_term_valid(input.unscaled.len(), input.bit_width, input.scale, scale) {
        return Err(overflow());
    }
    let delta = value_ops_step::decimal_term_scale_delta(input.scale, scale);
    decimal_row::at_more_places(limbs(&input.unscaled)?, delta).ok_or_else(overflow)
}

/// The total of a sum as a decimal of this type, or an overflow where its width does not hold the total.
pub fn decimal_total(total: [u64; 4], precision: i32, scale: i32, bit_width: u16) -> Result<DecimalValue> {
    decimal_of(total, DecimalShape { precision, scale, bit_width })
}

fn limbs(bytes: &[u8]) -> Result<[u64; 4]> { decimal_bytes::limbs_of(bytes).ok_or_else(overflow) }

/// Rounds a decimal to binary64, retaining signed underflow and IEEE infinities.
pub fn decimal_to_f64(value: &DecimalValue) -> f64 {
    rtdb_storage_encoding::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale)
}

fn exact(value: &Value) -> Result<Option<Exact>> {
    match value {
        Value::Decimal(value) => limbs(&value.unscaled).map(|limbs| Exact { limbs, scale: value.scale }).map(Some),
        _ => rtdb_storage_encoding::numeric::integer(value).map(|value| {
            limbs(&value.to_be_bytes()).map(|limbs| Exact { limbs, scale: 0 })
        }).transpose(),
    }
}

fn decimal_operation(op: Arithmetic, left: Exact, right: Exact, shape: DecimalShape) -> std::result::Result<[u64; 4], DecimalFault> {
    match op {
        Arithmetic::Add => decimal_row::total_of(left, right, false, shape),
        Arithmetic::Subtract => decimal_row::total_of(left, right, true, shape),
        Arithmetic::Multiply => decimal_row::product_of(left, right, shape),
        Arithmetic::Divide | Arithmetic::Remainder => decimal_division(op, left, right, shape),
    }
}

fn decimal_division(op: Arithmetic, left: Exact, right: Exact, shape: DecimalShape) -> std::result::Result<[u64; 4], DecimalFault> {
    if matches!(op, Arithmetic::Divide) {
        let (quotient, rest) = divided(decimal_row::quotient_parts(left, right, shape.scale));
        decimal_row::quotient_of(left, right, shape, &quotient, &rest)
    } else {
        let (quotient, rest) = divided(decimal_row::remainder_parts(left, right));
        decimal_row::remainder_of(left, right, shape, &quotient, &rest)
    }
}
