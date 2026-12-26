//! Catalog name hash over the complete byte sequence and its length.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn first(x: u64) -> u64 {
    (x ^ (x >> 30u64)).wrapping_mul(0xbf58_476d_1ce4_e5b9u64)
}

pub open spec fn second(x: u64) -> u64 {
    (x ^ (x >> 27u64)).wrapping_mul(0x94d0_49bb_1331_11ebu64)
}

pub open spec fn mixed(x: u64) -> u64 {
    let y = second(first(x));
    y ^ (y >> 31u64)
}

pub open spec fn keyed(h: u64, length: usize) -> u64 { h ^ (length as u64) }

pub open spec fn appended(h: u64, byte: u8) -> u64 {
    (h ^ (byte as u64)).wrapping_mul(0x0000_0100_0000_01b3u64)
}

pub open spec fn prefix(bytes: Seq<u8>, n: nat, start: u64) -> u64
    recommends n <= bytes.len(),
    decreases n,
{
    if n == 0 { start }
    else { appended(prefix(bytes, (n - 1) as nat, start), bytes[n - 1]) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first(x),
))]
pub(crate) fn mix_first(x: u64) -> u64 {
    (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == second(x),
))]
pub(crate) fn mix_second(x: u64) -> u64 {
    (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mixed(x),
))]
pub(crate) fn mix(x: u64) -> u64 {
    let y = mix_second(mix_first(x));
    y ^ (y >> 31)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0xcbf2_9ce4_8422_2325u64 ^ mixed(seed)),
))]
pub(crate) fn initial(seed: u64) -> u64 {
    0xcbf2_9ce4_8422_2325u64 ^ mix(seed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == appended(h, byte),
))]
pub(crate) fn append_byte(h: u64, byte: u8) -> u64 {
    (h ^ (byte as u64)).wrapping_mul(0x0000_0100_0000_01b3)
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == prefix(bytes@, bytes@.len(), start),
))]
pub(crate) fn fold_bytes(bytes: &[u8], start: u64) -> u64 {
    let mut h = start;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= bytes.len(), h == prefix(bytes@, i as nat, start),
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        h = append_byte(h, bytes[i]);
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(prefix, 2);
            assert(h == prefix(bytes@, i as nat, start));
        }
    }
    h
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == keyed(h, length),
))]
pub(crate) fn with_length(h: u64, length: usize) -> u64 {
    h ^ (length as u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mixed(keyed(h, length)),
))]
pub(crate) fn finish(h: u64, length: usize) -> u64 {
    mix(with_length(h, length))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((((h >> 32u64) ^ h) & 0x7fff_ffffu64) as i32),
        out >= 0,
))]
pub(crate) fn catalog_id(h: u64) -> i32 {
    let folded = (h >> 32) ^ h;
    #[cfg(verus_keep_ghost)]
    proof! { assert((folded & 0x7fff_ffffu64) <= 0x7fff_ffffu64) by (bit_vector); }
    (folded & 0x7fff_ffffu64) as i32
}
