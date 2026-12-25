//! The type of `left + right`, `-`, `*`, `/` and `%`, for each pair of types.
//!
//! The planner, the catalogue and the arithmetic of a row read this one table, so a row has the type of its plan. An
//! integer can grow past its planned type between operators; beside a decimal or an interval its width decides nothing, so
//! the type stays the planned one there too. `verification/verus/operator_type` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::coercion::Width;
use rtdb_value::logical::TimeUnit;

use crate::common_type::{Number, common_number, finer_unit};
use crate::decimal_shape::{DecimalOp, arithmetic_shape, remainder_shape};

#[cfg(verus_keep_ghost)]
use crate::common_type::{common, is_float, the_order_of_two_types_decides_nothing};
#[cfg(verus_keep_ghost)]
use crate::decimal_shape::digits_of;
#[cfg(verus_keep_ghost)]
use rtdb_value::logical::units;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The five operators of arithmetic.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum Arithmetic { Add, Subtract, Multiply, Divide, Remainder }

/// The parts that an interval type has.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum Span {
    /// Months only.
    Months,
    /// Days and milliseconds.
    Days,
    /// Months, days and microseconds.
    Micro,
    /// Months, days and nanoseconds.
    Nano,
}

/// A type that an operator takes or gives. The width of a time and the name of a zone decide nothing here.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
pub enum Kind {
    Number(Number),
    Date,
    Timestamp { unit: TimeUnit, zoned: bool },
    Time(TimeUnit),
    Duration(TimeUnit),
    Interval(Span),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn finer(left: TimeUnit, right: TimeUnit) -> TimeUnit {
    if units(left) >= units(right) { left } else { right }
}

pub open spec fn is_integer(number: Number) -> bool { number is Signed || number is Unsigned }

/// The precision and the scale that an exact number counts with. An integer has 32 digits, whatever its width.
pub open spec fn operand_digits(number: Number) -> (i32, i32) {
    match number {
        Number::Decimal { precision, scale, .. } => (precision, scale),
        _ => (32i32, 0i32),
    }
}

pub open spec fn decimal_op(op: Arithmetic) -> DecimalOp {
    match op {
        Arithmetic::Multiply => DecimalOp::Product,
        Arithmetic::Divide => DecimalOp::Quotient,
        _ => DecimalOp::Sum,
    }
}

/// The decimal of `+ - * /`, or none where its scale is no `i32`.
pub open spec fn shaped(op: Arithmetic, left: (i32, i32), right: (i32, i32)) -> Option<Number> {
    let scale = digits_of(decimal_op(op), left.1 as int, right.1 as int);
    let short = left.0 <= 32 && right.0 <= 32;
    if i32::MIN <= scale <= i32::MAX {
        Some(Number::Decimal {
            precision: if short { 32i32 } else { 64i32 },
            scale: scale as i32,
            bit_width: if short { 128u16 } else { 256u16 },
        })
    } else {
        None
    }
}

/// What `%` leaves of an integer and a decimal: the type of the decimal, down to the ones.
pub open spec fn rest(precision: i32, scale: i32, bit_width: u16) -> Option<Number> {
    if scale >= 0 {
        Some(Number::Decimal { precision, scale, bit_width })
    } else if precision - scale > 76 {
        None
    } else {
        Some(Number::Decimal {
            precision: (precision - scale) as i32,
            scale: 0,
            bit_width: if precision - scale <= 38 { 128u16 } else { 256u16 },
        })
    }
}

pub open spec fn number_result(op: Arithmetic, left: Number, right: Number) -> Option<Number> {
    if is_float(left) || is_float(right) || (is_integer(left) && is_integer(right)) {
        common(left, right)
    } else if op is Remainder {
        match (left, right) {
            (Number::Decimal { precision, scale, bit_width }, Number::Signed(_)) => rest(precision, scale, bit_width),
            (Number::Decimal { precision, scale, bit_width }, Number::Unsigned(_)) => rest(precision, scale, bit_width),
            (Number::Signed(_), Number::Decimal { precision, scale, bit_width }) => rest(precision, scale, bit_width),
            (Number::Unsigned(_), Number::Decimal { precision, scale, bit_width }) => rest(precision, scale, bit_width),
            _ => common(left, right),
        }
    } else {
        shaped(op, operand_digits(left), operand_digits(right))
    }
}

/// The unit that holds each part of an interval that is shorter than a day.
pub open spec fn held(span: Span, unit: TimeUnit) -> TimeUnit {
    match span {
        Span::Months => unit,
        Span::Days => TimeUnit::Millisecond,
        Span::Micro => TimeUnit::Microsecond,
        Span::Nano => TimeUnit::Nanosecond,
    }
}

pub open spec fn joined(left: Span, right: Span) -> Span {
    if left is Nano || right is Nano {
        Span::Nano
    } else if left is Months && right is Months {
        Span::Months
    } else {
        Span::Micro
    }
}

/// `base` moved by `offset`.
pub open spec fn shifted(base: Kind, offset: Kind) -> Option<Kind> {
    match (base, offset) {
        (Kind::Timestamp { unit, zoned }, Kind::Duration(by)) => Some(Kind::Timestamp { unit: finer(unit, by), zoned }),
        (Kind::Timestamp { unit, zoned }, Kind::Interval(span)) =>
            Some(Kind::Timestamp { unit: finer(unit, held(span, unit)), zoned }),
        (Kind::Date, Kind::Duration(_)) => Some(Kind::Timestamp { unit: TimeUnit::Microsecond, zoned: false }),
        (Kind::Date, Kind::Interval(_)) => Some(Kind::Timestamp { unit: TimeUnit::Microsecond, zoned: false }),
        (Kind::Duration(one), Kind::Duration(other)) => Some(Kind::Duration(finer(one, other))),
        (Kind::Interval(one), Kind::Interval(other)) => Some(Kind::Interval(joined(one, other))),
        _ => None,
    }
}

/// The type of `left op right`, or none where the pair has no such operator.
pub open spec fn result(op: Arithmetic, left: Kind, right: Kind) -> Option<Kind> {
    match (left, right) {
        (Kind::Number(one), Kind::Number(other)) => match number_result(op, one, other) {
            Some(number) => Some(Kind::Number(number)),
            None => None,
        },
        (Kind::Duration(_), Kind::Number(_)) => if op is Multiply || op is Divide { Some(left) } else { None },
        (Kind::Interval(_), Kind::Number(_)) => if op is Multiply || op is Divide { Some(left) } else { None },
        (Kind::Number(_), Kind::Duration(_)) => if op is Multiply { Some(right) } else { None },
        (Kind::Number(_), Kind::Interval(_)) => if op is Multiply { Some(right) } else { None },
        _ => match op {
            Arithmetic::Add => if shifted(left, right) is Some { shifted(left, right) } else { shifted(right, left) },
            Arithmetic::Subtract => match (left, right) {
                (Kind::Timestamp { unit: one, zoned }, Kind::Timestamp { unit: other, zoned: both }) =>
                    if zoned == both { Some(Kind::Duration(finer(one, other))) } else { None },
                (Kind::Time(one), Kind::Time(other)) => Some(Kind::Duration(finer(one, other))),
                (Kind::Date, Kind::Date) => Some(Kind::Number(Number::Signed(Width::W32))),
                _ => shifted(left, right),
            },
            _ => None,
        },
    }
}

pub proof fn the_finer_unit_is_one(left: TimeUnit, right: TimeUnit)
    ensures finer(left, right) == finer(right, left),
{
}

/// Law OPERATOR-TYPE-1. A sum and a product have the same type in either order.
pub proof fn the_order_of_a_sum_and_a_product_decides_nothing(op: Arithmetic, left: Kind, right: Kind)
    requires op is Add || op is Multiply,
    ensures result(op, left, right) == result(op, right, left),
{
    match (left, right) {
        (Kind::Number(one), Kind::Number(other)) => the_order_of_two_types_decides_nothing(one, other),
        (Kind::Duration(one), Kind::Duration(other)) => the_finer_unit_is_one(one, other),
        _ => {}
    }
}

/// Law OPERATOR-TYPE-2. A moved timestamp keeps its zone or its absence, and its unit holds each tick of the timestamp and
/// of what moved it.
pub proof fn a_moved_timestamp_loses_no_tick(op: Arithmetic, unit: TimeUnit, zoned: bool, offset: Kind)
    requires
        op is Add || op is Subtract,
        offset is Duration || offset is Interval,
    ensures
        result(op, Kind::Timestamp { unit, zoned }, offset) matches Some(Kind::Timestamp { unit: moved, zoned: kept })
            && kept == zoned
            && units(unit) <= units(moved)
            && (offset matches Kind::Duration(by) ==> units(by) <= units(moved))
            && (offset == Kind::Interval(Span::Days) ==> 1_000 <= units(moved))
            && (offset == Kind::Interval(Span::Micro) ==> 1_000_000 <= units(moved))
            && (offset == Kind::Interval(Span::Nano) ==> 1_000_000_000 <= units(moved)),
{
}

/// Law OPERATOR-TYPE-3. Between two timestamps lies a duration that holds each tick of both. A local time and an instant
/// have no difference.
pub proof fn a_difference_loses_no_tick(left: TimeUnit, right: TimeUnit, zoned: bool, other: bool)
    ensures
        zoned != other ==> result(Arithmetic::Subtract, Kind::Timestamp { unit: left, zoned }, Kind::Timestamp { unit: right, zoned: other }) is None,
        zoned == other ==> (result(Arithmetic::Subtract, Kind::Timestamp { unit: left, zoned }, Kind::Timestamp { unit: right, zoned: other })
            matches Some(Kind::Duration(unit)) && units(left) <= units(unit) && units(right) <= units(unit)),
{
}

/// Law OPERATOR-TYPE-4. Beside anything but an integer or a float, the width of an integer decides nothing. So an integer
/// that a row holds in a longer type than its plan gives a result of the planned type.
pub proof fn the_width_of_an_integer_decides_nothing(op: Arithmetic, planned: Number, held: Number, beside: Kind)
    requires
        is_integer(planned),
        is_integer(held),
        beside matches Kind::Number(number) ==> number is Decimal,
    ensures
        result(op, Kind::Number(planned), beside) == result(op, Kind::Number(held), beside),
        result(op, beside, Kind::Number(planned)) == result(op, beside, Kind::Number(held)),
{
}

} // verus!

/// The precision and the scale of an exact number, or none for a float.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> is_float(number),
    out matches Some(digits) ==> digits == operand_digits(number),
))]
fn exact_operand(number: Number) -> Option<(i32, i32)> {
    match number {
        Number::Decimal { precision, scale, .. } => Some((precision, scale)),
        Number::Signed(_) | Number::Unsigned(_) => Some((32, 0)),
        Number::Half | Number::Real | Number::Double => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rest(precision, scale, bit_width)))]
fn rest_type(precision: i32, scale: i32, bit_width: u16) -> Option<Number> {
    match remainder_shape(precision, scale, bit_width) {
        Some(shape) => Some(Number::Decimal { precision: shape.precision, scale: shape.scale, bit_width: shape.bit_width }),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == number_result(op, left, right)))]
fn number_type(op: Arithmetic, left: Number, right: Number) -> Option<Number> {
    let (one, other) = match (exact_operand(left), exact_operand(right)) {
        (Some(one), Some(other)) => (one, other),
        _ => return common_number(left, right),
    };
    let op = match (left, right) {
        (Number::Decimal { precision, scale, bit_width }, Number::Signed(_) | Number::Unsigned(_)) => match op {
            Arithmetic::Remainder => return rest_type(precision, scale, bit_width),
            _ => op,
        },
        (Number::Signed(_) | Number::Unsigned(_), Number::Decimal { precision, scale, bit_width }) => match op {
            Arithmetic::Remainder => return rest_type(precision, scale, bit_width),
            _ => op,
        },
        (Number::Decimal { .. }, Number::Decimal { .. }) => op,
        _ => return common_number(left, right),
    };
    let shape = match op {
        Arithmetic::Add | Arithmetic::Subtract => arithmetic_shape(DecimalOp::Sum, one, other),
        Arithmetic::Multiply => arithmetic_shape(DecimalOp::Product, one, other),
        Arithmetic::Divide => arithmetic_shape(DecimalOp::Quotient, one, other),
        Arithmetic::Remainder => return common_number(left, right),
    };
    match shape {
        Some(shape) => Some(Number::Decimal { precision: shape.precision, scale: shape.scale, bit_width: shape.bit_width }),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(span, unit)))]
fn held_unit(span: Span, unit: TimeUnit) -> TimeUnit {
    match span {
        Span::Months => unit,
        Span::Days => TimeUnit::Millisecond,
        Span::Micro => TimeUnit::Microsecond,
        Span::Nano => TimeUnit::Nanosecond,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(left, right)))]
fn joined_span(left: Span, right: Span) -> Span {
    match (left, right) {
        (Span::Nano, _) => Span::Nano,
        (_, Span::Nano) => Span::Nano,
        (Span::Months, Span::Months) => Span::Months,
        _ => Span::Micro,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shifted(base, offset)))]
fn moved(base: Kind, offset: Kind) -> Option<Kind> {
    match (base, offset) {
        (Kind::Timestamp { unit, zoned }, Kind::Duration(by)) => Some(Kind::Timestamp { unit: finer_unit(unit, by), zoned }),
        (Kind::Timestamp { unit, zoned }, Kind::Interval(span)) =>
            Some(Kind::Timestamp { unit: finer_unit(unit, held_unit(span, unit)), zoned }),
        (Kind::Date, Kind::Duration(_) | Kind::Interval(_)) =>
            Some(Kind::Timestamp { unit: TimeUnit::Microsecond, zoned: false }),
        (Kind::Duration(one), Kind::Duration(other)) => Some(Kind::Duration(finer_unit(one, other))),
        (Kind::Interval(one), Kind::Interval(other)) => Some(Kind::Interval(joined_span(one, other))),
        _ => None,
    }
}

/// The type of `left op right`, or none where the pair has no such operator or no type holds the result.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == result(op, left, right)))]
pub fn arithmetic_type(op: Arithmetic, left: Kind, right: Kind) -> Option<Kind> {
    match (left, right) {
        (Kind::Number(one), Kind::Number(other)) => match number_type(op, one, other) {
            Some(number) => Some(Kind::Number(number)),
            None => None,
        },
        (Kind::Duration(_) | Kind::Interval(_), Kind::Number(_)) => match op {
            Arithmetic::Multiply | Arithmetic::Divide => Some(left),
            _ => None,
        },
        (Kind::Number(_), Kind::Duration(_) | Kind::Interval(_)) => match op {
            Arithmetic::Multiply => Some(right),
            _ => None,
        },
        _ => match op {
            Arithmetic::Add => match moved(left, right) {
                Some(kind) => Some(kind),
                None => moved(right, left),
            },
            Arithmetic::Subtract => match (left, right) {
                (Kind::Timestamp { unit: one, zoned }, Kind::Timestamp { unit: other, zoned: both }) =>
                    if zoned == both { Some(Kind::Duration(finer_unit(one, other))) } else { None },
                (Kind::Time(one), Kind::Time(other)) => Some(Kind::Duration(finer_unit(one, other))),
                (Kind::Date, Kind::Date) => Some(Kind::Number(Number::Signed(Width::W32))),
                _ => moved(left, right),
            },
            _ => None,
        },
    }
}
