//! Canonical order-preserving encoding of signed 64-bit values.

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn signed_spec(number: i64) -> u64 { (number as u64) ^ 0x8000_0000_0000_0000u64 }

pub proof fn signed_words(a: i64, b: i64)
    ensures
        (signed_spec(a) < signed_spec(b)) == (a < b),
        (signed_spec(a) == signed_spec(b)) == (a == b),
{
    assert((((a as u64) ^ 0x8000_0000_0000_0000u64) < ((b as u64) ^ 0x8000_0000_0000_0000u64)) == (a < b)) by (bit_vector);
    assert((((a as u64) ^ 0x8000_0000_0000_0000u64) == ((b as u64) ^ 0x8000_0000_0000_0000u64)) == (a == b)) by (bit_vector);
}
}

/// A signed number as an unsigned word in the same order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == signed_spec(number)))]
pub fn signed_order(number: i64) -> u64 { (number as u64) ^ 0x8000_0000_0000_0000 }

/// A signed instant or integer as eight bytes ordered as the numbers are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == big_endian::bytes(signed_spec(micros))))]
pub fn ordered_instant(micros: i64) -> [u8; 8] { big_endian::encode(signed_order(micros)) }

/// Reads the number that [`ordered_instant`] wrote, and the bytes after it. Fewer than eight bytes hold no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> key@.len() >= 8,
        out matches Some((number, rest)) ==> key@ == big_endian::bytes(signed_spec(number)) + rest@,
))]
pub fn split_instant(key: &[u8]) -> Option<(i64, &[u8])> {
    match big_endian::split(key) {
        Some((word, rest)) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(((((word ^ 0x8000_0000_0000_0000u64) as i64) as u64) ^ 0x8000_0000_0000_0000u64) == word) by (bit_vector);
            };
            Some(((word ^ 0x8000_0000_0000_0000) as i64, rest))
        }
        None => None,
    }
}
