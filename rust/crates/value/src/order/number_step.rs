//! The sign, radix and exponent of a finite binary64 written in decimal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fractional(place: u64) -> bool { place < 1074 }

pub open spec fn exponent(place: u64) -> int {
    if fractional(place) { 1074 - place } else { place - 1074 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bits >= 9223372036854775808,
))]
pub(super) fn negative(bits: u64) -> bool {
    bits >= 0x8000_0000_0000_0000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fractional(place),
))]
pub(super) fn uses_five(place: u64) -> bool {
    place < 1_074
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires place >= 1074,
    ensures out == place - 1074,
))]
pub(super) fn twos(place: u64) -> u64 {
    place - 1_074
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires place < 1074,
    ensures out == 1074 - place,
))]
pub(super) fn fives(place: u64) -> u64 {
    1_074 - place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == fractional(place), out.1 == exponent(place),
))]
pub(super) fn power(place: u64) -> (bool, u64) {
    if uses_five(place) {
        (true, fives(place))
    } else {
        (false, twos(place))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (bits >= 9223372036854775808), out.1 == fractional(place), out.2 == exponent(place),
))]
pub(super) fn product(bits: u64, place: u64) -> (bool, bool, u64) {
    let (of_five, times) = power(place);
    (negative(bits), of_five, times)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == places as int,
))]
pub(super) fn decimal_scale(places: i32) -> i64 {
    places as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*order is Some),
))]
pub(super) fn decided<T>(order: &Option<T>) -> bool {
    order.is_some()
}
