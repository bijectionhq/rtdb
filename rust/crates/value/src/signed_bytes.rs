//! A signed number of 128 bits as its 16 bytes in two's complement, the most significant first.
//!
//! `verification/verus/stored_values` mounts this file.

#![allow(unexpected_cfgs)]

use crate::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The 16 bytes of `number`: its high word, then its low word.
pub open spec fn bytes(number: i128) -> Seq<u8> {
    big_endian::bytes(((number as u128) >> 64u128) as u64) + big_endian::bytes((number as u128) as u64)
}

pub proof fn sixteen_bytes(number: i128)
    ensures bytes(number).len() == 16,
{
}

/// Two numbers with the same bytes are one.
pub proof fn one_number(a: i128, b: i128)
    requires bytes(a) == bytes(b),
    ensures a == b,
{
    let (high, low) = (((a as u128) >> 64u128) as u64, (a as u128) as u64);
    let (other_high, other_low) = (((b as u128) >> 64u128) as u64, (b as u128) as u64);
    big_endian::heads(big_endian::bytes(high), big_endian::bytes(other_high), big_endian::bytes(low), big_endian::bytes(other_low));
    big_endian::value_bytes(high);
    big_endian::value_bytes(other_high);
    big_endian::value_bytes(low);
    big_endian::value_bytes(other_low);
    assert(a == b) by (bit_vector) requires
        ((a as u128) >> 64u128) as u64 == ((b as u128) >> 64u128) as u64,
        (a as u128) as u64 == (b as u128) as u64;
}

}

/// The bytes of `number`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes(number)))]
pub fn encode(number: i128) -> Vec<u8> {
    let word = number as u128;
    let mut out: Vec<u8> = Vec::with_capacity(16);
    out.extend_from_slice(&big_endian::encode((word >> 64) as u64));
    out.extend_from_slice(&big_endian::encode(word as u64));
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= bytes(number)); }
    out
}

/// The number that `data` holds. Only 16 bytes hold one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> data@.len() == 16,
    out matches Some(number) ==> bytes(number) == data@,
))]
pub fn read(data: &[u8]) -> Option<i128> {
    if data.len() != 16 { return None; }
    let Some((high, after)) = big_endian::split(data) else { return None };
    let Some((low, _rest)) = big_endian::split(after) else { return None };
    let number = ((high as u128) << 64 | low as u128) as i128;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(((number as u128) >> 64u128) as u64 == high && (number as u128) as u64 == low) by (bit_vector)
            requires number == (((high as u128) << 64u128) | low as u128) as i128;
        assert(_rest@.len() == 0);
        assert(bytes(number) =~= data@);
    }
    Some(number)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_signed_number_has_the_bytes_that_the_library_gives_it() {
        for number in [0, 1, -1, 99_500, -99_500, i128::from(u64::MAX), i128::from(u64::MAX) + 1, i128::MIN, i128::MAX] {
            assert_eq!(encode(number), number.to_be_bytes());
            assert_eq!(read(&number.to_be_bytes()), Some(number));
        }
        assert_eq!([read(&[]), read(&[0; 15]), read(&[0; 17])], [None; 3]);
    }
}
