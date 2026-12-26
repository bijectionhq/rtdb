//! Register binding admission and the lowercase tag of a local hint.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum ReadFailure { Missing, Denied, Failed }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn digit(n: int) -> int {
    if n < 10 { n + 48 } else { n + 87 }
}

pub open spec fn encoding(byte: u8, pair: (u8, u8)) -> bool {
    pair.0 == digit((byte / 16) as int) && pair.1 == digit((byte % 16) as int)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !same_registers,
))]
pub(crate) fn refuse_move(same_registers: bool) -> bool {
    !same_registers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !reserved,
))]
pub(crate) fn data_pool(reserved: bool) -> bool {
    !reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Missing <==> missing),
        (out is Denied <==> !missing && denied),
        (out is Failed <==> !missing && !denied),
))]
pub(crate) fn read_failure(missing: bool, denied: bool) -> ReadFailure {
    if missing {
        ReadFailure::Missing
    } else if denied {
        ReadFailure::Denied
    } else {
        ReadFailure::Failed
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes <= usize::MAX / 2,
    ensures out == 2 * bytes,
))]
pub(crate) fn tag_length(bytes: usize) -> usize {
    bytes * 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == byte / 16 && out < 16,
))]
pub(crate) fn high(byte: u8) -> u8 {
    byte / 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == byte % 16 && out < 16,
))]
pub(crate) fn low(byte: u8) -> u8 {
    byte % 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n < 16,
    ensures out == digit(n as int),
))]
pub(crate) fn hex_digit(n: u8) -> u8 {
    if n < 10 { 48 + n } else { 87 + n }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoding(byte, out),
))]
pub(crate) fn hex_pair(byte: u8) -> (u8, u8) {
    (hex_digit(high(byte)), hex_digit(low(byte)))
}
