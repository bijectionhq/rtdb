//! A sixteen-byte word, most significant byte first.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes as a number, the first highest.
#[verifier::opaque]
pub open spec fn number(bytes: Seq<u8>) -> int
    decreases bytes.len(),
{
    if bytes.len() == 0 { 0 } else { 256 * number(bytes.drop_last()) + bytes.last() as int }
}

proof fn append_byte(bytes: Seq<u8>, i: int)
    requires 0 <= i < bytes.len(),
    ensures number(bytes.take(i + 1)) == 256 * number(bytes.take(i)) + bytes[i] as int,
{
    reveal(number);
    assert(bytes.take(i + 1).drop_last() =~= bytes.take(i));
    assert(bytes.take(i + 1).last() == bytes[i]);
}

proof fn append_word(bytes: Seq<u8>, i: int)
    requires 0 <= i, i + 4 <= bytes.len(),
    ensures number(bytes.take(i + 4)) == 0x1_0000_0000int * number(bytes.take(i))
        + 0x100_0000int * bytes[i] + 0x1_0000int * bytes[i + 1] + 256int * bytes[i + 2] + bytes[i + 3],
{
    append_byte(bytes, i);
    append_byte(bytes, i + 1);
    append_byte(bytes, i + 2);
    append_byte(bytes, i + 3);
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0x100_0000int * a + 0x1_0000int * b + 256int * c + d,
))]
fn word(a: u8, b: u8, c: u8, d: u8) -> u32 {
    ((a as u32 * 256 + b as u32) * 256 + c as u32) * 256 + d as u32
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == number(bytes@)))]
pub fn read(bytes: &[u8; 16]) -> u128 {
    let a = word(bytes[0], bytes[1], bytes[2], bytes[3]);
    let b = word(bytes[4], bytes[5], bytes[6], bytes[7]);
    let c = word(bytes[8], bytes[9], bytes[10], bytes[11]);
    let d = word(bytes[12], bytes[13], bytes[14], bytes[15]);
    let high = a as u64 * 0x1_0000_0000 + b as u64;
    let low = c as u64 * 0x1_0000_0000 + d as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(number(bytes@.take(0)) == 0) by { reveal(number); }
        append_word(bytes@, 0);
        append_word(bytes@, 4);
        append_word(bytes@, 8);
        append_word(bytes@, 12);
        assert(bytes@.take(16) =~= bytes@);
    }
    high as u128 * 0x1_0000_0000_0000_0000u128 + low as u128
}

#[cfg(test)]
mod tests {
    #[test]
    fn every_byte_has_its_big_endian_weight() {
        for i in 0..16 {
            for byte in 0..=u8::MAX {
                let mut bytes = [0xff; 16];
                bytes[i] = byte;
                assert_eq!(super::read(&bytes), u128::from_be_bytes(bytes));
            }
        }
    }
}
