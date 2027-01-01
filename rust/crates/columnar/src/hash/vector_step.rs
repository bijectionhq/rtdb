//! The rounds of the 32-bit xxHash, and how a cell is told apart before it is hashed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn round(acc: u32, lane: u32) -> u32 {
    acc.wrapping_add(lane.wrapping_mul(0x85eb_ca77u32)).rotate_left(13).wrapping_mul(0x9e37_79b1u32)
}

pub(super) open spec fn short(seed: u32) -> u32 { seed.wrapping_add(0x1656_67b1u32) }

pub(super) open spec fn word(hash: u32, lane: u32) -> u32 {
    hash.wrapping_add(lane.wrapping_mul(0xc2b2_ae3du32)).rotate_left(17).wrapping_mul(0x27d4_eb2fu32)
}

pub(super) open spec fn byte(hash: u32, value: u8) -> u32 {
    hash.wrapping_add((value as u32).wrapping_mul(0x1656_67b1u32)).rotate_left(11).wrapping_mul(0x9e37_79b1u32)
}

pub(super) open spec fn spread(hash: u32) -> u32 {
    let first = (hash ^ (hash >> 15u32)).wrapping_mul(0x85eb_ca77u32);
    let second = (first ^ (first >> 13u32)).wrapping_mul(0xc2b2_ae3du32);
    second ^ (second >> 16u32)
}

/// The bytes of a decimal coefficient of `bits` bits, or zero where no column stores that width.
pub(super) open spec fn coefficient_width(bits: u16) -> int {
    if bits == 32 { 4 } else if bits == 64 { 8 } else if bits == 128 { 16 } else if bits == 256 { 32 } else { 0 }
}
}

/// How a time of day lies in its column.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TimeCell { Narrow, Wide, Unstored }

/// One accumulator further by one lane of a stripe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == round(acc, lane),
))]
pub(super) fn lane_round(acc: u32, lane: u32) -> u32 {
    acc.wrapping_add(lane.wrapping_mul(0x85eb_ca77u32)).rotate_left(13).wrapping_mul(0x9e37_79b1u32)
}

/// The four accumulators before the first stripe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == seed.wrapping_add(0x9e37_79b1u32).wrapping_add(0x85eb_ca77u32),
    out.1 == seed.wrapping_add(0x85eb_ca77u32),
    out.2 == seed,
    out.3 == seed.wrapping_sub(0x9e37_79b1u32),
))]
pub(super) fn stripe_seeds(seed: u32) -> (u32, u32, u32, u32) {
    (
        seed.wrapping_add(0x9e37_79b1u32).wrapping_add(0x85eb_ca77u32),
        seed.wrapping_add(0x85eb_ca77u32),
        seed,
        seed.wrapping_sub(0x9e37_79b1u32),
    )
}

/// The four accumulators as one after the last stripe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == one.rotate_left(1).wrapping_add(two.rotate_left(7)).wrapping_add(three.rotate_left(12))
        .wrapping_add(four.rotate_left(18)),
))]
pub(super) fn stripes_joined(one: u32, two: u32, three: u32, four: u32) -> u32 {
    one.rotate_left(1).wrapping_add(two.rotate_left(7)).wrapping_add(three.rotate_left(12)).wrapping_add(four.rotate_left(18))
}

/// The start of a hash of less than one stripe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == short(seed),
))]
pub(super) fn short_seed(seed: u32) -> u32 {
    seed.wrapping_add(0x1656_67b1u32)
}

/// The hash one whole word of the tail further.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == word(hash, lane),
))]
pub(super) fn word_round(hash: u32, lane: u32) -> u32 {
    hash.wrapping_add(lane.wrapping_mul(0xc2b2_ae3du32)).rotate_left(17).wrapping_mul(0x27d4_eb2fu32)
}

/// The hash one last byte further.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == byte(hash, value),
))]
pub(super) fn byte_round(hash: u32, value: u8) -> u32 {
    hash.wrapping_add((value as u32).wrapping_mul(0x1656_67b1u32)).rotate_left(11).wrapping_mul(0x9e37_79b1u32)
}

/// Spreads each bit of the hash over the whole of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == spread(hash),
))]
pub(super) fn avalanche(hash: u32) -> u32 {
    let first = (hash ^ (hash >> 15u32)).wrapping_mul(0x85eb_ca77u32);
    let second = (first ^ (first >> 13u32)).wrapping_mul(0xc2b2_ae3du32);
    second ^ (second >> 16u32)
}

/// The hash of a truth value, as the JVM has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    value ==> out == 17,
    !value ==> out == 19,
))]
pub(super) fn truth_hash(value: bool) -> i32 {
    if value { 17 } else { 19 }
}

/// How many bytes the coefficient of a decimal of `bits` bits fills. `None` where no column stores that width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(bytes) => bytes as int == coefficient_width(bits) && bytes > 0,
        None => coefficient_width(bits) == 0,
    },
))]
pub(super) fn coefficient_bytes(bits: u16) -> Option<usize> {
    match bits {
        32 => Some(4),
        64 => Some(8),
        128 => Some(16),
        256 => Some(32),
        _ => None,
    }
}

/// How a time of day of `bits` bits is stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Narrow <==> bits == 32,
    out is Wide <==> bits == 64,
))]
pub(super) fn time_cell(bits: u8) -> TimeCell {
    match bits {
        32 => TimeCell::Narrow,
        64 => TimeCell::Wide,
        _ => TimeCell::Unstored,
    }
}

/// Whether a row lies in its array, and the array is of the type of its field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (row < rows && same_type),
))]
pub(super) fn cell_stands(row: usize, rows: usize, same_type: bool) -> bool {
    row < rows && same_type
}

/// Whether the values of a column have to be decoded first: its extension is stored in another type than its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (extended && !in_carrier),
))]
pub(super) fn needs_decoding(extended: bool, in_carrier: bool) -> bool {
    extended && !in_carrier
}

/// Whether the items of a run are hashed without their order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (list && marked),
))]
pub(super) fn is_unordered(list: bool, marked: bool) -> bool {
    list && marked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named && !recognized),
))]
pub(crate) fn unknown_extension(named: bool, recognized: bool) -> bool {
    named && !recognized
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (missing || bottom),
))]
pub(crate) fn null_hash_cell(missing: bool, bottom: bool) -> bool {
    missing || bottom
}

#[test]
fn hashing_distinguishes_missing_cells_and_unknown_extensions() {
    assert!(!unknown_extension(false, false));
    assert!(unknown_extension(true, false));
    assert!(!unknown_extension(true, true));
    assert!(null_hash_cell(true, false));
    assert!(null_hash_cell(false, true));
    assert!(!null_hash_cell(false, false));
}
