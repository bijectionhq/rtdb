//! A protobuf key carries the wire type in its low three bits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn number_of(key: u8) -> int {
    key as int / 8
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == number_of(key),
        8 * (out as int) <= (key as int) < 8 * (out as int) + 8,
))]
pub(super) fn field_number(key: u8) -> u8 {
    key / 8
}
