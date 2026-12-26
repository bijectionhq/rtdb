//! The checksum of a journal frame, one byte at a time, and the bounds that a replay moves past each frame.
//!
//! `verification/verus/w29_c02_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// One bit of the reflected IEEE CRC-32.
pub(super) open spec fn divided(remainder: u32) -> u32 {
    if remainder & 1u32 == 1u32 { (remainder >> 1u32) ^ 0xedb8_8320u32 } else { remainder >> 1u32 }
}

} // verus!

/// The remainder after one more bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == divided(remainder)))]
pub(super) const fn divide_bit(remainder: u32) -> u32 {
    if remainder & 1u32 == 1u32 { (remainder >> 1u32) ^ 0xedb8_8320u32 } else { remainder >> 1u32 }
}

/// The entry of the table that `byte` selects at `remainder`. The table has 256 entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((remainder ^ (byte as u32)) & 0xffu32) as usize,
    out < 256,
))]
pub(super) fn table_slot(remainder: u32, byte: u8) -> usize {
    let wide = byte as u32;
    let low = (remainder ^ wide) & 0xffu32;
    #[cfg(verus_keep_ghost)]
    proof! { assert(((remainder ^ wide) & 0xffu32) < 256u32) by (bit_vector); }
    low as usize
}

/// The remainder after one more byte, whose table entry is `entry`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (remainder >> 8u32) ^ entry))]
pub(super) fn divide_byte(remainder: u32, entry: u32) -> u32 {
    (remainder >> 8u32) ^ entry
}

/// The sequence that a frame states. A log without a next sequence refuses the frame, whatever it states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    next matches Some(sequence) ==> out == sequence,
    next is None ==> out == u64::MAX,
))]
pub(super) fn stated_sequence(next: Option<u64>) -> u64 {
    match next {
        Some(sequence) => sequence,
        None => u64::MAX,
    }
}

/// The bytes of a payload behind the `width` that its sequence took.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width <= size,
    ensures out + width == size,
))]
pub(super) fn behind_sequence(size: u64, width: u64) -> u64 {
    size - width
}

/// Where the live frames start after a frame that ends at `end`. A frame that the checkpoint covers is not live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    covered ==> out == end,
    !covered ==> out == start,
))]
pub(super) fn live_start(covered: bool, start: u64, end: u64) -> u64 {
    if covered { end } else { start }
}
