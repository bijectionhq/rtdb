//! Big-endian publication keys and the evidence of a unit-set upload.

#![forbid(unsafe_code)]
#![allow(clippy::indexing_slicing, reason = "The read contracts bound each offset into the fixed producer space.")]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn word16(space: Seq<u8>, at: int) -> int {
    space[at] * 256 + space[at + 1]
}

pub open spec fn word32(space: Seq<u8>, at: int) -> int {
    word16(space, at) * 65536 + word16(space, at + 2)
}

pub open spec fn word64(space: Seq<u8>, at: int) -> int {
    word32(space, at) * 4294967296 + word32(space, at + 4)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == high * 256 + low,
))]
pub(crate) fn pack16(high: u8, low: u8) -> u16 {
    (high as u16) * 256 + low as u16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= 30,
    ensures out == word16(space@, at as int),
))]
pub(crate) fn read16(space: &[u8; 32], at: usize) -> u16 {
    pack16(space[at], space[at + 1])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == high * 65536 + low,
))]
pub(crate) fn pack32(high: u16, low: u16) -> u32 {
    (high as u32) * 65536 + low as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= 28,
    ensures out == word32(space@, at as int),
))]
pub(crate) fn read32(space: &[u8; 32], at: usize) -> u32 {
    pack32(read16(space, at), read16(space, at + 2))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == high * 4294967296 + low,
))]
pub(crate) fn pack64(high: u32, low: u32) -> u64 {
    (high as u64) * 4294967296 + low as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= 24,
    ensures out == word64(space@, at as int),
))]
pub(crate) fn read64(space: &[u8; 32], at: usize) -> u64 {
    pack64(read32(space, at), read32(space, at + 4))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == word64(space@, 0), out.1 == word64(space@, 8),
        out.2 == word64(space@, 16), out.3 == word64(space@, 24),
))]
pub(crate) fn space_words(space: &[u8; 32]) -> (u64, u64, u64, u64) {
    (read64(space, 0), read64(space, 8), read64(space, 16), read64(space, 24))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if written { Some(name) } else { None },
))]
pub(crate) fn confirmed_name<T>(written: bool, name: T) -> Option<T> {
    if written { Some(name) } else { None }
}
