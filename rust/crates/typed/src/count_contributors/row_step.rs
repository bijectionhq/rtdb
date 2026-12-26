//! Canonical contributor flags, projection, numeric fields and nesting limits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn child(depth: usize) -> Option<usize> {
    if depth == 0 { None } else { Some((depth - 1) as usize) }
}

pub open spec fn signed(bits: u64) -> int {
    if bits <= i64::MAX { bits as int } else { bits - 18446744073709551616int }
}

pub open spec fn present(byte: u8) -> Option<bool> {
    if byte == 0 { Some(false) } else if byte == 1 { Some(true) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named != Some(false),
))]
pub(super) fn selected(named: Option<bool>) -> bool {
    match named { None => true, Some(found) => found }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == present(byte),
))]
pub(super) fn flag(byte: u8) -> Option<bool> {
    match byte { 0 => Some(false), 1 => Some(true), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> raw <= usize::MAX,
))]
pub(super) fn fits_count(raw: u64) -> bool {
    raw <= usize::MAX as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if raw <= usize::MAX { Some(raw as usize) } else { None },
))]
pub(super) fn count(raw: u64) -> Option<usize> {
    if fits_count(raw) { Some(raw as usize) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == child(depth),
))]
pub(super) fn descend(depth: usize) -> Option<usize> {
    if depth > 0 { Some(depth - 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !null,
))]
pub(super) fn allowed_member(null: bool) -> bool {
    !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed(bits),
))]
pub(super) fn signed_word(bits: u64) -> i64 {
    if bits <= i64::MAX as u64 {
        bits as i64
    } else {
        -1 - (u64::MAX - bits) as i64
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == byte,
))]
pub(super) fn decimal_scale(byte: u8) -> u32 {
    byte as u32
}
