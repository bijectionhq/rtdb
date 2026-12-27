//! The sizes of the frequency sketch, its one-bit door and its packed 4-bit counters.
//!
//! `verification/verus/w30_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The counter in one half of a packed byte.
pub(super) open spec fn half(byte: int, high: bool) -> int {
    if high { byte / 16 } else { byte % 16 }
}

/// The bit of a byte of the door, read as zero or one.
pub(super) open spec fn bit_at(byte: int, bit: int) -> int {
    if bit == 0 { byte % 2 }
    else if bit == 1 { byte / 2 % 2 }
    else if bit == 2 { byte / 4 % 2 }
    else if bit == 3 { byte / 8 % 2 }
    else if bit == 4 { byte / 16 % 2 }
    else if bit == 5 { byte / 32 % 2 }
    else if bit == 6 { byte / 64 % 2 }
    else { byte / 128 % 2 }
}

pub(super) open spec fn weight(bit: int) -> int {
    if bit == 0 { 1 }
    else if bit == 1 { 2 }
    else if bit == 2 { 4 }
    else if bit == 3 { 8 }
    else if bit == 4 { 16 }
    else if bit == 5 { 32 }
    else if bit == 6 { 64 }
    else { 128 }
}

/// A counter after one more touch. It stays at its greatest value.
pub(super) open spec fn raised(count: int) -> int {
    if count < 15 { count + 1 } else { count }
}

pub(super) open spec fn capped(first: int, least: int) -> int {
    if first + least < 15 { first + least } else { 15 }
}
}

/// The bytes of the door, and the counters of each row. The pool bounds its frames far below the last case.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 64,
        4 * frames <= usize::MAX ==> out == if 4 * frames < 64 { 64 } else { 4 * frames },
))]
pub(super) fn width(frames: usize) -> usize {
    if frames <= 16 {
        64
    } else if frames <= usize::MAX / 4 {
        4 * frames
    } else {
        usize::MAX
    }
}

/// How many touches make one period of the sketch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        10 * frames <= usize::MAX ==> out == 10 * frames,
        10 * frames > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn period(frames: usize) -> usize {
    if frames <= usize::MAX / 10 { 10 * frames } else { usize::MAX }
}

/// The bits of a door of so many bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        8 * bytes <= usize::MAX ==> out == 8 * bytes,
        8 * bytes > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn door_bits(bytes: usize) -> usize {
    if bytes <= usize::MAX / 8 { 8 * bytes } else { usize::MAX }
}

/// The place of a hash among `places`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        places > 0 ==> out < places && out as int == hash as int % places as int,
        places == 0 ==> out == 0,
))]
pub(super) fn place_of(hash: usize, places: usize) -> usize {
    if places == 0 { 0 } else { hash % places }
}

/// Whether the period is over, so that the sketch ages before the next touch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> samples == period))]
pub(super) fn is_over(samples: usize, period: usize) -> bool {
    samples == period
}

/// The touches of the period with one more. The first touch after a period begins the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        samples == period ==> out == 1,
        samples < period ==> out == samples + 1,
))]
pub(super) fn next_sample(samples: usize, period: usize) -> usize {
    if samples == period || samples == usize::MAX { 1 } else { samples + 1 }
}

/// A packed byte with each of its two counters halved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        half(out as int, true) == half(byte as int, true) / 2,
        half(out as int, false) == half(byte as int, false) / 2,
))]
pub(super) fn halved(byte: u8) -> u8 {
    byte / 32 * 16 + byte % 16 / 2
}

/// The bit that `door` names in its byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == bit_at(byte as int, door as int % 8),
        out <= 1,
))]
pub(super) fn seen_bit(byte: u8, door: usize) -> u8 {
    let bit = door % 8;
    if bit == 0 {
        byte % 2
    } else if bit == 1 {
        byte / 2 % 2
    } else if bit == 2 {
        byte / 4 % 2
    } else if bit == 3 {
        byte / 8 % 2
    } else if bit == 4 {
        byte / 16 % 2
    } else if bit == 5 {
        byte / 32 % 2
    } else if bit == 6 {
        byte / 64 % 2
    } else {
        byte / 128 % 2
    }
}

/// The value of the bit that `door` names in its byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == weight(door as int % 8)))]
pub(super) fn door_weight(door: usize) -> u8 {
    let bit = door % 8;
    if bit == 0 {
        1
    } else if bit == 1 {
        2
    } else if bit == 2 {
        4
    } else if bit == 3 {
        8
    } else if bit == 4 {
        16
    } else if bit == 5 {
        32
    } else if bit == 6 {
        64
    } else {
        128
    }
}

/// The byte of the door after a first touch of `door`, or `None` where the door was touched before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> bit_at(byte as int, door as int % 8) == 1,
        out matches Some(next) ==> next as int == byte as int + weight(door as int % 8),
))]
pub(super) fn opened(byte: u8, door: usize) -> Option<u8> {
    let value = door_weight(door);
    if seen_bit(byte, door) == 1 || byte > 255 - value { None } else { Some(byte + value) }
}

/// The counter that `column` names in its byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == half(byte as int, column % 2 == 1),
        out <= 15,
))]
pub(super) fn count_at(byte: u8, column: usize) -> u8 {
    if column % 2 == 1 { byte / 16 } else { byte % 16 }
}

/// The packed byte after one more touch of `column`. The other counter stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        half(out as int, column % 2 == 1) == raised(half(byte as int, column % 2 == 1)),
        half(out as int, column % 2 != 1) == half(byte as int, column % 2 != 1),
))]
pub(super) fn counted(byte: u8, column: usize) -> u8 {
    if column % 2 == 1 {
        if byte / 16 < 15 { byte + 16 } else { byte }
    } else if byte % 16 < 15 {
        byte + 1
    } else {
        byte
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= one && out <= other,
        out == one || out == other,
))]
pub(super) fn least(one: u8, other: u8) -> u8 {
    if other < one { other } else { one }
}

/// The estimate: the door's bit on top of the least counter, up to the greatest count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(first as int, least as int)))]
pub(super) fn estimated(first: u8, least: u8) -> u8 {
    if least >= 15 || first >= 15 - least { 15 } else { first + least }
}
