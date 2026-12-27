//! What one lane, the last bytes and the length make of a MurmurHash3 x86 32-bit state.
//!
//! `verification/verus/w38_c10_steps` mounts this file and `rust/crates/scalar` verifies it in place.
//! A rotation is written as two shifts, so that its contract speaks of the bits it moves.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn left_15(word: u32) -> u32 {
    (word << 15u32) | (word >> 17u32)
}

pub(super) open spec fn left_13(word: u32) -> u32 {
    (word << 13u32) | (word >> 19u32)
}

pub(super) open spec fn mix_of(lane: u32) -> u32 {
    left_15(lane.wrapping_mul(0xcc9e_2d51u32)).wrapping_mul(0x1b87_3593u32)
}

pub(super) open spec fn advance_of(hash: u32) -> u32 {
    left_13(hash).wrapping_mul(5u32).wrapping_add(0xe654_6b64u32)
}

/// The bytes behind the last whole lane, the first one lowest.
pub(super) open spec fn tail_of(rest: Seq<u8>) -> u32 {
    if rest.len() == 0 {
        0u32
    } else if rest.len() == 1 {
        rest[0] as u32
    } else if rest.len() == 2 {
        (rest[0] as u32) | ((rest[1] as u32) << 8u32)
    } else {
        ((rest[0] as u32) | ((rest[1] as u32) << 8u32)) | ((rest[2] as u32) << 16u32)
    }
}

pub(super) open spec fn high_16(hash: u32) -> u32 {
    hash ^ (hash >> 16u32)
}

pub(super) open spec fn high_13(hash: u32) -> u32 {
    hash ^ (hash >> 13u32)
}

pub(super) open spec fn finish_of(hash: u32, length: u32) -> u32 {
    high_16(high_13(high_16(hash ^ length).wrapping_mul(0x85eb_ca6bu32)).wrapping_mul(0xc2b2_ae35u32))
}

}

/// A lane before it enters the hash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mix_of(lane)))]
#[allow(clippy::manual_rotate, reason = "The contract speaks of the shifted bits.")]
pub(super) fn mixed(lane: u32) -> u32 {
    let word = lane.wrapping_mul(0xcc9e_2d51u32);
    let turned = (word << 15u32) | (word >> 17u32);
    turned.wrapping_mul(0x1b87_3593u32)
}

/// The hash with a lane in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == hash ^ mix_of(lane)))]
pub(super) fn absorbed(hash: u32, lane: u32) -> u32 {
    hash ^ mixed(lane)
}

/// The hash moved on behind a whole lane.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advance_of(hash)))]
#[allow(clippy::manual_rotate, reason = "The contract speaks of the shifted bits.")]
pub(super) fn advanced(hash: u32) -> u32 {
    let turned = (hash << 13u32) | (hash >> 19u32);
    turned.wrapping_mul(5u32).wrapping_add(0xe654_6b64u32)
}

/// The hash after one more whole lane.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advance_of(hash ^ mix_of(lane))))]
pub(super) fn stepped(hash: u32, lane: u32) -> u32 {
    advanced(absorbed(hash, lane))
}

/// The lane of the bytes behind the last whole one. There are three of them at most.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tail_of(rest@)))]
pub(super) fn tail_lane(rest: &[u8]) -> u32 {
    let count = rest.len();
    if count == 0 {
        0u32
    } else if count == 1 {
        rest[0] as u32
    } else if count == 2 {
        (rest[0] as u32) | ((rest[1] as u32) << 8u32)
    } else {
        ((rest[0] as u32) | ((rest[1] as u32) << 8u32)) | ((rest[2] as u32) << 16u32)
    }
}

/// The hash with the last bytes in it. A key of whole lanes has none, and its hash stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rest@.len() == 0 { hash } else { hash ^ mix_of(tail_of(rest@)) },
))]
pub(super) fn with_tail(hash: u32, rest: &[u8]) -> u32 {
    let count = rest.len();
    if count == 0 { hash } else { absorbed(hash, tail_lane(rest)) }
}

/// The upper half of a hash laid over its lower half.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == high_16(hash)))]
pub(super) fn over_16(hash: u32) -> u32 {
    hash ^ (hash >> 16u32)
}

/// The upper bits of a hash laid over the ones 13 places below them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == high_13(hash)))]
pub(super) fn over_13(hash: u32) -> u32 {
    hash ^ (hash >> 13u32)
}

/// The answer for a key of `length` bytes whose bytes are all in `hash`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == finish_of(hash, length)))]
pub(super) fn finished(hash: u32, length: u32) -> u32 {
    let first = over_16(hash ^ length).wrapping_mul(0x85eb_ca6bu32);
    let second = over_13(first).wrapping_mul(0xc2b2_ae35u32);
    over_16(second)
}
