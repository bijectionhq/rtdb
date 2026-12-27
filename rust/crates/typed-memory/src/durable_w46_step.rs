//! Reflected IEEE CRC-32, one table entry per possible low byte.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn bits(byte: u8, count: nat) -> u32
    decreases count,
{
    if count == 0 {
        byte as u32
    } else {
        let prior = bits(byte, (count - 1) as nat);
        let shifted = prior >> 1u32;
        if prior & 1u32 == 1u32 { shifted ^ 0xedb8_8320u32 } else { shifted }
    }
}

pub(super) open spec fn ieee(table: Seq<u32>) -> bool {
    table.len() == 256 && forall|i: int| 0 <= i < 256 ==> #[trigger] table[i] == bits(i as u8, 8)
}

pub(super) open spec fn appended(sum: u32, byte: u8) -> u32 {
    let index = ((sum & 255u32) as u8) ^ byte;
    (sum >> 8u32) ^ bits(index, 8)
}

pub(super) open spec fn prefix(start: u32, bytes: Seq<u8>, n: nat) -> u32
    recommends n <= bytes.len(),
    decreases n,
{
    if n == 0 { start }
    else { appended(prefix(start, bytes, (n - 1) as nat), bytes[n - 1]) }
}

}

/// Eight reflected polynomial steps consume one byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bits(byte, 8)))]
const fn entry(byte: u8) -> u32 {
    let mut value = byte as u32;
    let mut bit = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant bit <= 8, value == bits(byte, bit as nat),
        decreases 8 - bit,
    ))]
    while bit < 8 {
        value = if value & 1 == 1 { (value >> 1) ^ 0xedb8_8320 } else { value >> 1 };
        bit += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(bits, 2);
            assert(value == bits(byte, bit as nat));
        }
    }
    value
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the table index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ieee(out@)))]
pub(super) const fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut index = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= 256,
            forall|i: int| 0 <= i < index ==> #[trigger] table@[i] == bits(i as u8, 8),
        decreases 256 - index,
    ))]
    while index < 256 {
        table[index] = entry(index as u8);
        index += 1;
    }
    table
}

/// Complement the previous checksum before extending it and the resulting register before returning it.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the input and a byte indexes the table.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(table@),
    ensures out == (prefix(seed ^ u32::MAX, bytes@, bytes@.len()) ^ u32::MAX),
))]
pub(super) fn checksum(seed: u32, bytes: &[u8], table: &[u32; 256]) -> u32 {
    let mut sum = seed ^ u32::MAX;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(table@),
            at <= bytes.len(),
            sum == prefix(seed ^ u32::MAX, bytes@, at as nat),
        decreases bytes.len() - at,
    ))]
    while at < bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert((sum & 255u32) <= 255u32) by (bit_vector); }
        let index = ((sum & 255) as u8) ^ bytes[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(table@[index as int] == bits(index, 8)); }
        sum = (sum >> 8) ^ table[index as usize];
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(prefix, 2);
            assert(sum == prefix(seed ^ u32::MAX, bytes@, at as nat));
        }
    }
    sum ^ u32::MAX
}
