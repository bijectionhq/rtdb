//! The decimal type that holds every value of two decimal types.
//!
//! `verification/verus/decimal_join` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn wider(left: int, right: int) -> int {
    if left >= right { left } else { right }
}

/// The precision that keeps the fraction digits of the finer type and the integer digits of the longer one.
pub open spec fn needed(left: (i32, i32), right: (i32, i32)) -> int {
    wider(left.0 - left.1, right.0 - right.1) + wider(left.1 as int, right.1 as int)
}

} // verus!

/// The `(precision, scale)` that holds `left` and `right`, or none if that precision is no `i32`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> i32::MIN <= needed(left, right) <= i32::MAX,
        out matches Some(joined) ==> joined.0 == needed(left, right) && joined.1 == wider(left.1 as int, right.1 as int),
))]
pub(super) fn joined(left: (i32, i32), right: (i32, i32)) -> Option<(i32, i32)> {
    let scale = if left.1 >= right.1 { left.1 } else { right.1 };
    let (one, other) = (left.0 as i64 - left.1 as i64, right.0 as i64 - right.1 as i64);
    let precision = (if one >= other { one } else { other }) + scale as i64;
    if precision < i32::MIN as i64 || precision > i32::MAX as i64 { return None; }
    Some((precision as i32, scale))
}
