//! The heads of numbers, each with the width of its type, and the root of a flattened value.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::held::Held;
#[cfg(verus_keep_ghost)]
use crate::held::{Shown, shown};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last of `nodes` nodes, since every member comes before its parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nodes > 0 ==> out == nodes - 1,
        nodes == 0 ==> out == 0,
))]
pub(crate) fn root(nodes: usize) -> usize {
    if nodes > 0 { nodes - 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Signed(8, value as i64),
))]
pub(crate) fn signed_8(value: i8) -> Held<'static> {
    Held::Signed { bits: 8, value: value as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Signed(16, value as i64),
))]
pub(crate) fn signed_16(value: i16) -> Held<'static> {
    Held::Signed { bits: 16, value: value as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Signed(32, value as i64),
))]
pub(crate) fn signed_32(value: i32) -> Held<'static> {
    Held::Signed { bits: 32, value: value as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Unsigned(8, value as u64),
))]
pub(crate) fn unsigned_8(value: u8) -> Held<'static> {
    Held::Unsigned { bits: 8, value: value as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Unsigned(16, value as u64),
))]
pub(crate) fn unsigned_16(value: u16) -> Held<'static> {
    Held::Unsigned { bits: 16, value: value as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Unsigned(32, value as u64),
))]
pub(crate) fn unsigned_32(value: u32) -> Held<'static> {
    Held::Unsigned { bits: 32, value: value as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Float(16, word as u64),
))]
pub(crate) fn float_16(word: u16) -> Held<'static> {
    Held::Float { bits: 16, word: word as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Float(32, word as u64),
))]
pub(crate) fn float_32(word: u32) -> Held<'static> {
    Held::Float { bits: 32, word: word as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shown(out) == Shown::Float(64, word),
))]
pub(crate) fn float_64(word: u64) -> Held<'static> {
    Held::Float { bits: 64, word }
}
