//! How many bytes a UTF-8 group has, which byte may follow in it, and the code that its bytes spell.
//!
//! `verification/verus/w38_c10_steps` mounts this file and `rust/crates/scalar` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of the group that `first` begins, or 0 where it begins none.
pub(super) open spec fn width_of(first: u8) -> usize {
    if first <= 0x7f {
        1
    } else if 0xc2 <= first <= 0xdf {
        2
    } else if 0xe0 <= first <= 0xef {
        3
    } else if 0xf0 <= first <= 0xf4 {
        4
    } else {
        0
    }
}

pub(super) open spec fn lead_of(first: u8, width: usize) -> u32 {
    if width == 1 {
        first as u32
    } else if width == 2 {
        (first & 0x1fu8) as u32
    } else if width == 3 {
        (first & 0x0fu8) as u32
    } else {
        (first & 0x07u8) as u32
    }
}

pub(super) open spec fn least_of(first: u8) -> u8 {
    if first == 0xe0 { 0xa0u8 } else if first == 0xf0 { 0x90u8 } else { 0x80u8 }
}

pub(super) open spec fn greatest_of(first: u8) -> u8 {
    if first == 0xf4 { 0x8fu8 } else { 0xbfu8 }
}

pub(super) open spec fn follows(first: u8, consumed: usize, next: u8) -> bool {
    if consumed == 1 { least_of(first) <= next <= greatest_of(first) } else { 0x80 <= next <= 0xbf }
}

pub(super) open spec fn extend_of(code: u32, next: u8) -> u32 {
    (code << 6u32) | ((next & 0x3fu8) as u32)
}

}

/// How many bytes the group that `first` begins has, or 0 where no group begins with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == width_of(first)))]
pub(super) fn width(first: u8) -> usize {
    if first <= 0x7f {
        1
    } else if first < 0xc2 {
        0
    } else if first <= 0xdf {
        2
    } else if first <= 0xef {
        3
    } else if first <= 0xf4 {
        4
    } else {
        0
    }
}

/// The bits of the code that the first byte of a group of `width` bytes holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lead_of(first, width)))]
pub(super) fn lead_bits(first: u8, width: usize) -> u32 {
    if width == 1 {
        first as u32
    } else if width == 2 {
        (first & 0x1fu8) as u32
    } else if width == 3 {
        (first & 0x0fu8) as u32
    } else {
        (first & 0x07u8) as u32
    }
}

/// The least second byte behind `first`. A lesser one would spell a code that a shorter group holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least_of(first)))]
pub(super) fn least_second(first: u8) -> u8 {
    if first == 0xe0 { 0xa0 } else if first == 0xf0 { 0x90 } else { 0x80 }
}

/// The greatest second byte behind `first`. A greater one would spell a code above the last character.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == greatest_of(first)))]
pub(super) fn greatest_second(first: u8) -> u8 {
    if first == 0xf4 { 0x8f } else { 0xbf }
}

/// Whether `next` goes on with the group that `first` began, of which `consumed` bytes are read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> follows(first, consumed, next)))]
pub(super) fn continues(first: u8, consumed: usize, next: u8) -> bool {
    let least = if consumed == 1 { least_second(first) } else { 0x80 };
    let greatest = if consumed == 1 { greatest_second(first) } else { 0xbf };
    if next < least { false } else { next <= greatest }
}

/// The code with the bits of one more byte behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == extend_of(code, next)))]
pub(super) fn extended(code: u32, next: u8) -> u32 {
    (code << 6u32) | ((next & 0x3fu8) as u32)
}

/// Whether the group still lacks a byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> consumed < width))]
pub(super) fn lacks(consumed: usize, width: usize) -> bool {
    consumed < width
}

/// The code of a whole group. A group that was cut short, and a byte that begins none, spell nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if consumed == width { Some(code) } else { None::<u32> },
))]
pub(super) fn whole(consumed: usize, width: usize, code: u32) -> Option<u32> {
    if consumed == width { Some(code) } else { None }
}
