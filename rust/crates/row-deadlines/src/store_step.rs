//! The unique simple, lowercase spelling of a timer UUID.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn digit(c: u8) -> Option<u8> {
    if 48 <= c <= 57 { Some((c - 48) as u8) }
    else if 97 <= c <= 102 { Some((c - 87) as u8) }
    else { None }
}

pub(crate) open spec fn pair(high: u8, low: u8) -> Option<u8> {
    match (digit(high), digit(low)) {
        (Some(h), Some(l)) => Some((16 * h + l) as u8),
        (None, _) | (Some(_), None) => None,
    }
}

pub(crate) open spec fn byte_at(name: Seq<u8>, i: int) -> Option<u8> {
    pair(name[2 * i], name[2 * i + 1])
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len == 32,
))]
pub(super) fn simple_width(len: usize) -> bool {
    len == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 48 <= c <= 57,
))]
pub(super) fn decimal(c: u8) -> bool {
    48 <= c && c <= 57
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 97 <= c <= 102,
))]
pub(super) fn lower_hex(c: u8) -> bool {
    97 <= c && c <= 102
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == digit(c), out matches Some(n) ==> n < 16,
))]
pub(super) fn nibble(c: u8) -> Option<u8> {
    if decimal(c) { Some(c - 48) }
    else if lower_hex(c) { Some(c - 87) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires high < 16, low < 16,
    ensures out == 16 * high + low,
))]
pub(super) fn join_digits(high: u8, low: u8) -> u8 {
    high * 16 + low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pair(high, low),
))]
pub(super) fn hex_byte(high: u8, low: u8) -> Option<u8> {
    match (nibble(high), nibble(low)) {
        (Some(h), Some(l)) => Some(join_digits(h, l)),
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires name@.len() == 32, i < 16,
    ensures out == byte_at(name@, i as int),
))]
pub(super) fn timer_byte(name: &[u8], i: usize) -> Option<u8> {
    hex_byte(name[2 * i], name[2 * i + 1])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => name@.len() == 32 &&
            forall|i: int| 0 <= i < 16 ==> #[trigger] byte_at(name@, i) == Some(bytes@[i]),
        None => name@.len() != 32 ||
            exists|i: int| 0 <= i < 16 && (#[trigger] byte_at(name@, i)) is None,
    },
))]
pub(super) fn parse_name(name: &[u8]) -> Option<[u8; 16]> {
    if !simple_width(name.len()) { return None; }
    let mut bytes = [0u8; 16];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            name@.len() == 32, i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] byte_at(name@, j) == Some(bytes@[j]),
        decreases 16 - i,
    ))]
    while i < 16 {
        match timer_byte(name, i) {
            Some(byte) => bytes[i] = byte,
            None => return None,
        }
        i += 1;
    }
    Some(bytes)
}
