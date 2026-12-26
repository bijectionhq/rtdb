//! The decimal type of `+ - * /` over two decimals, an integer counting as 32 digits without a fraction.
//!
//! A sum and a product keep every fraction digit. A quotient is rounded at its last one, a half away from zero. The
//! precision is 32 where both operands have at most 32 digits, and else 64, the largest. It does not grow with the
//! operands, so a result with more digits, such as a product of 40 digits over two `DECIMAL(20)`, is an overflow and
//! never cut. `verification/verus/decimal_shape` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The operators that the scale of a result depends on.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DecimalOp {
    /// `+` and `-`.
    Sum,
    Product,
    Quotient,
}

/// The digits of a decimal type and its width in bits.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DecimalShape {
    pub precision: i32,
    pub scale: i32,
    pub bit_width: u16,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The fraction digits of the exact result, and for a quotient one more than those of the product, at least six.
pub open spec fn digits_of(op: DecimalOp, left: int, right: int) -> int {
    match op {
        DecimalOp::Sum => if left >= right { left } else { right },
        DecimalOp::Product => left + right,
        DecimalOp::Quotient => if left + right + 1 >= 6 { left + right + 1 } else { 6 },
    }
}

/// The places that a scale has more than another.
pub open spec fn more_places(from: i32, scale: i32) -> int { if scale > from { scale - from } else { 0 } }

} // verus!

/// The type of the result, or none where its scale is no `i32`. Each operand is its precision and its scale.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i32::MIN <= digits_of(op, left.1 as int, right.1 as int) <= i32::MAX,
    out matches Some(shape) ==> shape.scale == digits_of(op, left.1 as int, right.1 as int),
    out matches Some(shape) ==> (shape.precision == 32 || shape.precision == 64),
    out matches Some(shape) ==> (shape.precision == 32 <==> left.0 <= 32 && right.0 <= 32),
    out matches Some(shape) ==> shape.bit_width == 4 * shape.precision,
))]
pub fn arithmetic_shape(op: DecimalOp, left: (i32, i32), right: (i32, i32)) -> Option<DecimalShape> {
    let (one, other) = (left.1 as i64, right.1 as i64);
    let scale = match op {
        DecimalOp::Sum => if one >= other { one } else { other },
        DecimalOp::Product => one + other,
        DecimalOp::Quotient => if one + other + 1 >= 6 { one + other + 1 } else { 6 },
    };
    if scale < i32::MIN as i64 || scale > i32::MAX as i64 { return None; }
    let (precision, bit_width) = if left.0 <= 32 && right.0 <= 32 { (32, 128) } else { (64, 256) };
    Some(DecimalShape { precision, scale: scale as i32, bit_width })
}

/// The type of what `%` leaves of an integer and a decimal, whichever is the divisor, or none where 256 bits do not hold it.
///
/// It is the decimal's own type, because the rest is no longer than the decimal and has no digit past its fraction. The
/// integer's type decides nothing: a row can hold a longer integer than its plan says, and its rest has the planned type
/// all the same. A decimal that counts in tens or hundreds takes the rest to the ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> scale < 0 && precision - scale > 76,
    // As many digits before the point as the decimal has, and room for each digit after it.
    out matches Some(shape) ==> shape.precision - shape.scale == precision - scale,
    out matches Some(shape) ==> shape.scale >= scale && shape.scale >= 0,
    out matches Some(shape) ==> (scale >= 0 ==> shape == DecimalShape { precision, scale, bit_width }),
    out matches Some(shape) ==> (scale < 0 ==> shape.scale == 0),
    out matches Some(shape) ==> (scale < 0 ==> shape.bit_width == if shape.precision <= 38 { 128int } else { 256int }),
))]
pub fn remainder_shape(precision: i32, scale: i32, bit_width: u16) -> Option<DecimalShape> {
    if scale >= 0 { return Some(DecimalShape { precision, scale, bit_width }); }
    let digits = precision as i64 - scale as i64;
    if digits > 76 { return None; }
    Some(DecimalShape { precision: digits as i32, scale: 0, bit_width: if digits <= 38 { 128 } else { 256 } })
}

/// The type of ROUND at `scale` places over a decimal of these digits, or none where it needs more than 76 digits, the most
/// that 256 bits hold.
///
/// Each place more than the decimal has is a digit more, so no value of the source is refused for its length. Fewer places
/// keep the precision, because the rounded number is no longer than the decimal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> precision + more_places(from, scale) > 76,
    out matches Some(shape) ==> shape.scale == scale && shape.precision == precision + more_places(from, scale),
    out matches Some(shape) ==> shape.bit_width >= bit_width,
    out matches Some(shape) ==> (scale <= from ==> shape.bit_width == bit_width),
    out matches Some(shape) ==> (scale > from ==> shape.bit_width >= if shape.precision <= 38 { 128int } else { 256int }),
))]
pub fn rounded_shape(precision: i32, from: i32, bit_width: u16, scale: i32) -> Option<DecimalShape> {
    let more = if scale > from { scale as i64 - from as i64 } else { 0 };
    let digits = precision as i64 + more;
    if digits > 76 { return None; }
    let needed = if more == 0 { 0 } else if digits <= 38 { 128 } else { 256 };
    Some(DecimalShape { precision: digits as i32, scale, bit_width: if bit_width >= needed { bit_width } else { needed } })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn arithmetic_checks_the_final_scale_after_widening_both_operands() {
    use DecimalOp::{Product, Quotient, Sum};
    for (op, left, right, expected) in [
        (Product, 2, 3, Some(5)),
        (Product, -2, 3, Some(1)),
        (Product, i32::MAX, 1, None),
        (Product, i32::MIN, -1, None),
        (Quotient, 2, 0, Some(6)),
        (Quotient, 4, 4, Some(9)),
        (Quotient, i32::MIN, i32::MIN, Some(6)),
        (Quotient, i32::MAX, -1, Some(i32::MAX)),
        (Quotient, i32::MAX, 0, None),
        (Sum, 2, 3, Some(3)),
        (Sum, i32::MIN, i32::MIN, Some(i32::MIN)),
    ] {
        for (precision, digits, bit_width) in [(32, 32, 128), (33, 64, 256)] {
            let shape = expected.map(|scale| DecimalShape { precision: digits, scale, bit_width });
            assert_eq!(arithmetic_shape(op, (precision, left), (32, right)), shape);
            assert_eq!(arithmetic_shape(op, (32, right), (precision, left)), shape);
        }
    }
}
