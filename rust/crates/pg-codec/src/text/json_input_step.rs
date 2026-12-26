//! JSON cursor movement, container admission and packed floating-point lists.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn begins_number(byte: u8) -> bool {
    byte == 45 || 48 <= byte <= 57
}

pub open spec fn floating(numeric: bool, marked: bool, digits: usize) -> bool {
    (digits > 64 || marked) && numeric
}

pub open spec fn skipped(byte: u8) -> bool {
    byte == 32 || byte == 9 || byte == 13 || byte == 10 || byte == 44 || byte == 58
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> skipped(byte),
))]
pub(crate) fn separator(byte: u8) -> bool {
    byte == b' ' || byte == b'\t' || byte == b'\r' || byte == b'\n' || byte == b',' || byte == b':'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if first == Some(91u8) { Some(true) } else if first == Some(123u8) { Some(false) } else { None },
))]
pub(crate) fn container(first: Option<u8>) -> Option<bool> {
    match first {
        Some(b'[') => Some(true),
        Some(b'{') => Some(false),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if depth < limit { Some((depth + 1) as usize) } else { None },
))]
pub(crate) fn descend(depth: usize, limit: usize) -> Option<usize> {
    if depth < limit { Some(depth + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + bytes <= usize::MAX,
    ensures out == start + bytes,
))]
pub(crate) fn token_end(start: usize, bytes: usize) -> usize {
    start + bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> begins_number(byte),
))]
pub(crate) fn number_start(byte: u8) -> bool {
    byte == b'-' || (b'0' <= byte && byte <= b'9')
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> floating(numeric, marked, digits),
))]
pub(crate) fn float_form(numeric: bool, marked: bool, digits: usize) -> bool {
    numeric && (marked || digits > 64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null || float),
))]
pub(crate) fn float_slot(null: bool, float: bool) -> bool {
    null || float
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (compatible && present),
))]
pub(crate) fn pack_floats(compatible: bool, present: bool) -> bool {
    compatible && present
}
