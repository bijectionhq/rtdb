//! The type that two numbers, or two times, compute in.
//!
//! The planner, the arithmetic of a row, GREATEST, LEAST, the elements of a list and the aggregates read this one rule. It
//! gives the same type in either order, and over integers a type that holds every number of both.
//! `verification/verus/common_type` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coercion::Width;
use rtdb_storage_encoding::logical::{TimeUnit, decimal_join::joined};
use rtdb_storage_encoding::widening::widens;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::coercion::most;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::logical::{decimal_join::{needed, wider}, units};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A type of numbers.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Number {
    Signed(Width),
    Unsigned(Width),
    /// A float of 16 bits.
    Half,
    /// A float of 32 bits.
    Real,
    /// A float of 64 bits.
    Double,
    Decimal { precision: i32, scale: i32, bit_width: u16 },
}

/// Which zone the common type of two timestamps has.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CommonZone {
    /// None: both are local times.
    Local,
    /// The only zone that there is.
    Named,
    /// UTC, because the two name different zones.
    Utc,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn is_float(number: Number) -> bool { number is Half || number is Real || number is Double }

/// Numbers that widen to DOUBLE beside a float, closed under mixing signed and unsigned integers (`u32` beside any signed
/// integer widens to `i64`).
pub open spec fn is_long(number: Number) -> bool {
    number == Number::Signed(Width::W64)
        || number == Number::Unsigned(Width::W32)
        || number == Number::Unsigned(Width::W64)
        || number is Decimal
}

pub open spec fn width_for(precision: int) -> int {
    if precision <= 9 { 32 } else if precision <= 18 { 64 } else if precision <= 38 { 128 } else { 256 }
}

/// The digits of the largest integer of an integer type, signed or not.
pub open spec fn digits_of(width: Width) -> int {
    match width { Width::W8 => 3, Width::W16 => 5, Width::W32 => 10, Width::W64 => 20 }
}

/// The digits and the scale of an exact number.
pub open spec fn exact(number: Number) -> (i32, i32) {
    match number {
        Number::Signed(width) | Number::Unsigned(width) => (digits_of(width) as i32, 0i32),
        Number::Decimal { precision, scale, .. } => (precision, scale),
        _ => (0i32, 0i32),
    }
}

pub open spec fn longer(left: Width, right: Width) -> Width { if most(left) <= most(right) { right } else { left } }

/// A signed integer beside an unsigned one: the signed type if it is the longer, else the next longer signed one.
pub open spec fn mixed(signed: Width, unsigned: Width) -> Number {
    if most(signed) > most(unsigned) {
        Number::Signed(signed)
    } else {
        match unsigned {
            Width::W8 => Number::Signed(Width::W16),
            Width::W16 => Number::Signed(Width::W32),
            Width::W32 => Number::Signed(Width::W64),
            Width::W64 => Number::Decimal { precision: 20, scale: 0, bit_width: 128 },
        }
    }
}

/// The common type of two numbers.
pub open spec fn common(left: Number, right: Number) -> Option<Number> {
    if left == right {
        Some(left)
    } else if left is Double || right is Double {
        Some(Number::Double)
    } else if is_float(left) || is_float(right) {
        Some(if is_long(left) || is_long(right) { Number::Double } else { Number::Real })
    } else if left is Decimal || right is Decimal {
        let precision = needed(exact(left), exact(right));
        if i32::MIN <= precision <= i32::MAX {
            Some(Number::Decimal {
                precision: precision as i32,
                scale: wider(exact(left).1 as int, exact(right).1 as int) as i32,
                bit_width: width_for(precision) as u16,
            })
        } else {
            None
        }
    } else {
        match (left, right) {
            (Number::Signed(a), Number::Signed(b)) => Some(Number::Signed(longer(a, b))),
            (Number::Unsigned(a), Number::Unsigned(b)) => Some(Number::Unsigned(longer(a, b))),
            (Number::Signed(a), Number::Unsigned(b)) => Some(mixed(a, b)),
            (Number::Unsigned(a), Number::Signed(b)) => Some(mixed(b, a)),
            _ => None,
        }
    }
}

/// `value` is a number of the integer type `number`.
pub open spec fn is_integer_of(number: Number, value: int) -> bool {
    match number {
        Number::Signed(width) => -most(width) - 1 <= value <= most(width),
        Number::Unsigned(width) => 0 <= value <= 2 * most(width) + 1,
        _ => false,
    }
}

/// Law COMMON-TYPE-1. The common type of two numbers is the same in either order.
pub proof fn the_order_of_two_types_decides_nothing(left: Number, right: Number)
    ensures common(left, right) == common(right, left),
{
}

/// Law COMMON-TYPE-2. The common type of two integer types holds every number of both. Where it is a decimal, it has the
/// 20 digits of the longest integer and no fraction.
pub proof fn the_common_type_holds_both_integers(left: Number, right: Number, value: int)
    requires
        left is Signed || left is Unsigned,
        right is Signed || right is Unsigned,
        is_integer_of(left, value) || is_integer_of(right, value),
    ensures
        common(left, right) matches Some(both) && (is_integer_of(both, value)
            || (both == Number::Decimal { precision: 20, scale: 0, bit_width: 128 }
                && -100_000_000_000_000_000_000 < value < 100_000_000_000_000_000_000)),
{
}

/// Law COMMON-TYPE-3. Of three types that are no decimals, the common type is the same whichever two meet first.
pub proof fn the_order_of_three_types_decides_nothing(a: Number, b: Number, c: Number)
    requires !(a is Decimal), !(b is Decimal), !(c is Decimal),
    ensures
        common(a, b) matches Some(ab) && common(b, c) matches Some(bc) && common(ab, c) == common(a, bc),
{
    if is_float(a) || is_float(b) || is_float(c) {
        if a is Double || b is Double || c is Double {
        } else {
            assert(common(a, b) is Some && common(b, c) is Some);
        }
    } else {
        match a {
            Number::Signed(_) => {}
            Number::Unsigned(_) => {}
            _ => {}
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_float(number)))]
fn float(number: Number) -> bool {
    match number {
        Number::Half | Number::Real | Number::Double => true,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_long(number)))]
fn long(number: Number) -> bool {
    match number {
        Number::Signed(Width::W64) | Number::Unsigned(Width::W32 | Width::W64) => true,
        Number::Decimal { .. } => true,
        _ => false,
    }
}

/// The digits and the scale of an exact number, or none for a float.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> is_float(number),
    out matches Some(digits) ==> digits == exact(number),
))]
fn exact_digits(number: Number) -> Option<(i32, i32)> {
    match number {
        Number::Signed(width) | Number::Unsigned(width) => Some((match width {
            Width::W8 => 3,
            Width::W16 => 5,
            Width::W32 => 10,
            Width::W64 => 20,
        }, 0)),
        Number::Decimal { precision, scale, .. } => Some((precision, scale)),
        Number::Half | Number::Real | Number::Double => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mixed(signed, unsigned)))]
fn mixed_signs(signed: Width, unsigned: Width) -> Number {
    if !widens(signed, unsigned) { return Number::Signed(signed); }
    match unsigned {
        Width::W8 => Number::Signed(Width::W16),
        Width::W16 => Number::Signed(Width::W32),
        Width::W32 => Number::Signed(Width::W64),
        Width::W64 => Number::Decimal { precision: 20, scale: 0, bit_width: 128 },
    }
}

/// The type that two numbers compute in, or none where no decimal type has the digits of both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == common(left, right)))]
pub fn common_number(left: Number, right: Number) -> Option<Number> {
    if float(left) || float(right) {
        return match (left, right) {
            (Number::Double, _) => Some(Number::Double),
            (_, Number::Double) => Some(Number::Double),
            (Number::Half, Number::Half) => Some(Number::Half),
            _ => Some(if long(left) || long(right) { Number::Double } else { Number::Real }),
        };
    }
    match (left, right) {
        (Number::Signed(a), Number::Signed(b)) => return Some(Number::Signed(if widens(a, b) { b } else { a })),
        (Number::Unsigned(a), Number::Unsigned(b)) => return Some(Number::Unsigned(if widens(a, b) { b } else { a })),
        (Number::Signed(a), Number::Unsigned(b)) => return Some(mixed_signs(a, b)),
        (Number::Unsigned(a), Number::Signed(b)) => return Some(mixed_signs(b, a)),
        (Number::Decimal { precision, scale, bit_width }, Number::Decimal { precision: p, scale: s, bit_width: w }) => {
            if precision == p && scale == s && bit_width == w { return Some(left); }
        }
        _ => {}
    }
    match (exact_digits(left), exact_digits(right)) {
        (Some(one), Some(other)) => match joined(one, other) {
            Some((precision, scale)) => {
                let bit_width = if precision <= 9 { 32 } else if precision <= 18 { 64 } else if precision <= 38 { 128 } else { 256 };
                Some(Number::Decimal { precision, scale, bit_width })
            }
            None => None,
        },
        _ => None,
    }
}

/// The finer of two units of time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == left || out == right,
    units(left) <= units(out),
    units(right) <= units(out),
))]
pub fn finer_unit(left: TimeUnit, right: TimeUnit) -> TimeUnit {
    match (left, right) {
        (TimeUnit::Nanosecond, _) | (_, TimeUnit::Nanosecond) => TimeUnit::Nanosecond,
        (TimeUnit::Microsecond, _) | (_, TimeUnit::Microsecond) => TimeUnit::Microsecond,
        (TimeUnit::Millisecond, _) | (_, TimeUnit::Millisecond) => TimeUnit::Millisecond,
        (TimeUnit::Second, TimeUnit::Second) => TimeUnit::Second,
    }
}

/// The zone of the common type of two timestamps. `left` and `right` say whether the side has a zone, and `same` whether
/// the two sides name the same one. `Named` is answered only where all the zones that there are, are one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Local <==> !left && !right,
    out is Named ==> (left != right || same),
    out is Utc <==> left && right && !same,
))]
pub fn common_zone(left: bool, right: bool, same: bool) -> CommonZone {
    match (left, right) {
        (false, false) => CommonZone::Local,
        (true, true) => if same { CommonZone::Named } else { CommonZone::Utc },
        _ => CommonZone::Named,
    }
}
