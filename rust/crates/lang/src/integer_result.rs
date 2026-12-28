//! The type of an integer that `+ - * / %` give over two signed integers.
//!
//! A plan gives the result the wider of the two types, and a row has that type wherever it holds the number. A number past
//! it widens the row to INTEGER or BIGINT, so a sum that comes back into the range later is no error. Where the plan's
//! type is written, such a number is an overflow. `verification/verus/integer_result` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coercion::{Entering, Refusal, Width, refusal};
use rtdb_storage_encoding::widening::widens;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::coercion::{fits, most};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The wider of two integer types.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == left || out == right,
    most(left) <= most(out),
    most(right) <= most(out),
))]
pub fn common_width(left: Width, right: Width) -> Width {
    if widens(left, right) { right } else { left }
}

/// The type of the number `value` over operands of the types `left` and `right`, or a refusal where BIGINT is too short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> !fits(value as int, Width::W64),
    out matches Err(why) ==> why is Overflow,
    out matches Ok(width) ==> fits(value as int, width),
    out matches Ok(width) ==> most(left) <= most(width) && most(right) <= most(width),
    fits(value as int, left) || fits(value as int, right) ==> (out == Ok::<Width, Refusal>(left) || out == Ok::<Width, Refusal>(right)),
    out matches Ok(width) ==> width == left || width == right || width is W32 || width is W64,
    out matches Ok(width) ==> (width is W64 && !(left is W64) && !(right is W64) ==> !fits(value as int, Width::W32)),
))]
pub fn result_width(left: Width, right: Width, value: i128) -> Result<Width, Refusal> {
    let common = common_width(left, right);
    if refusal(Entering::Integer { value, width: common }).is_none() { return Ok(common); }
    let wider = common_width(common, Width::W32);
    match refusal(Entering::Integer { value, width: wider }) {
        None => Ok(wider),
        Some(_) => match refusal(Entering::Integer { value, width: Width::W64 }) {
            None => Ok(Width::W64),
            Some(why) => Err(why),
        },
    }
}

/// `-value`, or the size of `value`, or none where the type of the operand does not hold it. Only the least number of a
/// type has no counterpart there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fits(value as int, width),
    ensures
        out matches Some(number) ==> number == if absolute && value >= 0 { value as int } else { -value },
        out matches Some(number) ==> fits(number as int, width),
        out is None ==> value == -most(width) - 1,
))]
pub fn sign_changed(value: i64, width: Width, absolute: bool) -> Option<i64> {
    if absolute && value >= 0 { return Some(value); }
    let least = match width {
        Width::W8 => -0x80,
        Width::W16 => -0x8000,
        Width::W32 => -0x8000_0000,
        Width::W64 => i64::MIN,
    };
    if value == least { None } else { Some(-value) }
}
