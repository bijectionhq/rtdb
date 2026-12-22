//! Bit laws that codec proofs share, each one `bit_vector` query. Include this file by `#[path]` and call a law
//! instead of restating its query.
//!
//! Words are unsigned. A signed word's sign is its top bit, so `zigzag_*` states the code on the cast word.

use vstd::prelude::*;

verus! {

/// ZigZag by shifts and its inverse, on the bits of an `i64`.
pub proof fn zigzag_64(n: u64)
    ensures ({
        let code = (n << 1u64) ^ (if n >> 63u64 == 1 { 0xffff_ffff_ffff_ffffu64 } else { 0u64 });
        n == (code >> 1u64) ^ (if code & 1 == 1 { 0xffff_ffff_ffff_ffffu64 } else { 0u64 })
    }),
{
    assert(n == (((n << 1u64) ^ (if n >> 63u64 == 1 { 0xffff_ffff_ffff_ffffu64 } else { 0u64 })) >> 1u64)
        ^ (if ((n << 1u64) ^ (if n >> 63u64 == 1 { 0xffff_ffff_ffff_ffffu64 } else { 0u64 })) & 1 == 1
            { 0xffff_ffff_ffff_ffffu64 } else { 0u64 })) by (bit_vector);
}

/// [`zigzag_64`] at 128 bits.
pub proof fn zigzag_128(n: u128)
    ensures ({
        let ones = 0xffff_ffff_ffff_ffff_ffff_ffff_ffff_ffffu128;
        let code = (n << 1u128) ^ (if n >> 127u128 == 1 { ones } else { 0u128 });
        n == (code >> 1u128) ^ (if code & 1 == 1 { ones } else { 0u128 })
    }),
{
    let ones = 0xffff_ffff_ffff_ffff_ffff_ffff_ffff_ffffu128;
    assert(n == (((n << 1u128) ^ (if n >> 127u128 == 1 { ones } else { 0u128 })) >> 1u128)
        ^ (if ((n << 1u128) ^ (if n >> 127u128 == 1 { ones } else { 0u128 })) & 1 == 1 { ones } else { 0u128 }))
        by (bit_vector) requires ones == 0xffff_ffff_ffff_ffff_ffff_ffff_ffff_ffffu128;
}

/// A base-128 group and the rest of its number are the number, and a continued byte is its group under a set top bit.
pub proof fn base128_group(n: u64)
    ensures
        n == ((n >> 7u64) << 7u64) | (n & 127),
        n >> 7u64 == n / 128,
        n & 127 == n % 128,
        (n & 127) | 128 == add(n & 127, 128),
{
    assert(n == ((n >> 7u64) << 7u64) | (n & 127)) by (bit_vector);
    assert(n >> 7u64 == n / 128) by (bit_vector);
    assert(n & 127 == n % 128) by (bit_vector);
    assert((n & 127) | 128 == add(n & 127, 128)) by (bit_vector);
}

/// Flipping the sign bit turns the signed order into the unsigned one: a sign-set word goes below every other, and
/// words of one sign keep their order.
pub proof fn sign_flip_order(a: u64, b: u64)
    ensures
        a >> 63u64 == b >> 63u64 ==> ((a ^ 0x8000_0000_0000_0000) < (b ^ 0x8000_0000_0000_0000)) == (a < b),
        a >> 63u64 == 1 && b >> 63u64 == 0 ==> (a ^ 0x8000_0000_0000_0000) < (b ^ 0x8000_0000_0000_0000),
{
    assert(a >> 63u64 == b >> 63u64
        ==> ((a ^ 0x8000_0000_0000_0000) < (b ^ 0x8000_0000_0000_0000)) == (a < b)) by (bit_vector);
    assert(a >> 63u64 == 1 && b >> 63u64 == 0
        ==> (a ^ 0x8000_0000_0000_0000) < (b ^ 0x8000_0000_0000_0000)) by (bit_vector);
}

/// Eight big-endian bytes determine their word.
pub proof fn word_bytes_injective(a: u64, b: u64)
    requires
        (a >> 56u64) as u8 == (b >> 56u64) as u8,
        (a >> 48u64) as u8 == (b >> 48u64) as u8,
        (a >> 40u64) as u8 == (b >> 40u64) as u8,
        (a >> 32u64) as u8 == (b >> 32u64) as u8,
        (a >> 24u64) as u8 == (b >> 24u64) as u8,
        (a >> 16u64) as u8 == (b >> 16u64) as u8,
        (a >> 8u64) as u8 == (b >> 8u64) as u8,
        a as u8 == b as u8,
    ensures a == b,
{
    assert(a == b) by (bit_vector)
        requires
            (a >> 56u64) as u8 == (b >> 56u64) as u8,
            (a >> 48u64) as u8 == (b >> 48u64) as u8,
            (a >> 40u64) as u8 == (b >> 40u64) as u8,
            (a >> 32u64) as u8 == (b >> 32u64) as u8,
            (a >> 24u64) as u8 == (b >> 24u64) as u8,
            (a >> 16u64) as u8 == (b >> 16u64) as u8,
            (a >> 8u64) as u8 == (b >> 8u64) as u8,
            a as u8 == b as u8;
}

}
