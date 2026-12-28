//! The one cursor over bytes that are not trusted yet.
//!
//! A [`Reader`] is the bytes that are left. Each operation takes a value off their front or refuses, and a refusal leaves
//! them as they were. What an operation answers is told by its encoding: the bytes that were left are the encoding of the
//! value and then the bytes that are left now. So a decoder that is made of these operations accepts only what its encoder
//! writes, and reads that back. No operation panics, allocates or overflows.
//!
//! The owner of the bytes says what a refusal means, in its own error. A signed number is a cast of the unsigned one, and
//! a float is made of its bits. `verification/verus/byte_reader` mounts this file.

#![allow(unexpected_cfgs)]

use crate::field;
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::big_endian,
    crate::field::{a_take_splits, bytes16, bytes32, number16, number32, numbers_have_one_form},
    vstd::{bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_from_le_bytes, spec_u64_to_le_bytes}, prelude::*},
};

/// Why bytes are not what a decoder asked for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Misread {
    /// Fewer bytes are left than the value has.
    Truncated,
    /// A part is longer than its reader admits.
    Limit,
    /// Bytes follow the last value.
    Trailing,
}

/// The bytes that are left.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Reader<'a> {
    left: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

impl Reader<'_> {
    /// The bytes that are left.
    pub closed spec fn rest(self) -> Seq<u8> { self.left@ }
}

/// Two bytes, the most significant first.
pub open spec fn bytes16_be(n: u16) -> Seq<u8> { seq![(n >> 8u16) as u8, n as u8] }

pub open spec fn number16_be(field: Seq<u8>) -> u16 { ((field[0] as u16) << 8u16) | field[1] as u16 }

/// Whether `why` is the reason to refuse a part of `length` bytes, of which `after` are there. The length is `None` where
/// it is cut off itself.
pub open spec fn refused_part(why: Misread, length: Option<int>, after: int, limit: int) -> bool {
    match length {
        None => why is Truncated,
        Some(length) => match why {
            Misread::Limit => length > limit,
            Misread::Truncated => length <= limit && after < length,
            Misread::Trailing => false,
        },
    }
}

/// The number in front of `tail` is the one that was written there.
pub proof fn begins16_be(n: u16, tail: Seq<u8>)
    ensures number16_be(bytes16_be(n) + tail) == n, bytes16_be(n).len() == 2,
{
    let input = bytes16_be(n) + tail;
    assert(input[0] == (n >> 8u16) as u8 && input[1] == n as u8);
    assert((((n >> 8u16) as u8 as u16) << 8u16) | (n as u8 as u16) == n) by (bit_vector);
}

pub proof fn begins16(n: u16, tail: Seq<u8>)
    ensures number16(bytes16(n) + tail) == n, bytes16(n).len() == 2,
{
    let head = bytes16(n);
    let input = head + tail;
    numbers_have_one_form();
    assert(number16(head) == n);
    assert(input[0] == head[0] && input[1] == head[1]);
}

pub proof fn begins32(n: u32, tail: Seq<u8>)
    ensures number32(bytes32(n) + tail) == n, bytes32(n).len() == 4,
{
    let head = bytes32(n);
    let input = head + tail;
    numbers_have_one_form();
    assert(number32(head) == n);
    assert(input[0] == head[0] && input[1] == head[1] && input[2] == head[2] && input[3] == head[3]);
}

pub proof fn begins32_be(n: u32, tail: Seq<u8>)
    ensures big_endian::value32(big_endian::bytes32(n) + tail) == n, big_endian::bytes32(n).len() == 4,
{
    let head = big_endian::bytes32(n);
    let input = head + tail;
    big_endian::value_bytes32(n);
    assert(input[0] == head[0] && input[1] == head[1] && input[2] == head[2] && input[3] == head[3]);
}

pub proof fn begins64_be(n: u64, tail: Seq<u8>)
    ensures big_endian::value(big_endian::bytes(n) + tail) == n, big_endian::bytes(n).len() == 8,
{
    let head = big_endian::bytes(n);
    let input = head + tail;
    big_endian::value_bytes(n);
    assert(input[0] == head[0] && input[1] == head[1] && input[2] == head[2] && input[3] == head[3]);
    assert(input[4] == head[4] && input[5] == head[5] && input[6] == head[6] && input[7] == head[7]);
}

proof fn one_form16_be(field: Seq<u8>)
    requires field.len() == 2,
    ensures bytes16_be(number16_be(field)) == field,
{
    let n = number16_be(field);
    let (a, b) = (field[0], field[1]);
    assert((n >> 8u16) as u8 == a && n as u8 == b) by (bit_vector) requires n == ((a as u16) << 8u16) | (b as u16);
    assert(bytes16_be(n) =~= field);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Reader<'a> {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rest() == bytes@))]
    pub fn new(bytes: &'a [u8]) -> Self { Self { left: bytes } }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.rest()))]
    pub fn left(&self) -> &'a [u8] { self.left }

    /// The next byte, which stays.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (if self.rest().len() > 0 { Some(self.rest()[0]) } else { None }),
    ))]
    pub fn peek(&self) -> Option<u8> { if self.left.is_empty() { None } else { Some(self.left[0]) } }

    /// Refuses bytes behind the last value.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> self.rest().len() == 0,
        out matches Err(why) ==> why is Trailing,
    ))]
    pub fn finish(self) -> Result<(), Misread> {
        if self.left.is_empty() { Ok(()) } else { Err(Misread::Trailing) }
    }

    /// The next `length` bytes.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(part) ==> part@.len() == length && old(self).rest() == part@ + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < length && final(self).rest() == old(self).rest(),
    ))]
    pub fn take(&mut self, length: usize) -> Result<&'a [u8], Misread> {
        match field::take(&mut self.left, length) {
            Some(part) => {
                #[cfg(verus_keep_ghost)]
                proof! { a_take_splits(old(self).rest(), length as int); }
                Ok(part)
            }
            None => Err(Misread::Truncated),
        }
    }

    /// The next `N` bytes, copied.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(part) ==> part@.len() == N && old(self).rest() == part@ + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < N && final(self).rest() == old(self).rest(),
    ))]
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], Misread> {
        match field::array::<N>(&mut self.left) {
            Some(part) => {
                #[cfg(verus_keep_ghost)]
                proof! { a_take_splits(old(self).rest(), N as int); }
                Ok(part)
            }
            None => Err(Misread::Truncated),
        }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(n) ==> old(self).rest() == seq![n] + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < 1 && final(self).rest() == old(self).rest(),
    ))]
    pub fn u8(&mut self) -> Result<u8, Misread> {
        let part = self.array::<1>()?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(part@ =~= seq![part@[0]]); }
        Ok(part[0])
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(n) ==> old(self).rest() == bytes16_be(n) + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < 2 && final(self).rest() == old(self).rest(),
    ))]
    pub fn u16_be(&mut self) -> Result<u16, Misread> {
        let part = self.array::<2>()?;
        #[cfg(verus_keep_ghost)]
        proof! { one_form16_be(part@); }
        Ok(((part[0] as u16) << 8u16) | part[1] as u16)
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(n) ==> old(self).rest() == big_endian::bytes32(n) + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < 4 && final(self).rest() == old(self).rest(),
    ))]
    pub fn u32_be(&mut self) -> Result<u32, Misread> {
        let part = self.array::<4>()?;
        #[cfg(verus_keep_ghost)]
        proof! {
            big_endian::bytes_value32(part@);
            assert(part@.take(4) =~= part@);
        }
        Ok(((part[0] as u32) << 24u32) | ((part[1] as u32) << 16u32) | ((part[2] as u32) << 8u32) | part[3] as u32)
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(n) ==> old(self).rest() == big_endian::bytes(n) + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < 8 && final(self).rest() == old(self).rest(),
    ))]
    pub fn u64_be(&mut self) -> Result<u64, Misread> {
        let part = self.array::<8>()?;
        #[cfg(verus_keep_ghost)]
        proof! {
            big_endian::bytes_value(part@);
            assert(part@.take(8) =~= part@);
        }
        Ok(((part[0] as u64) << 56u64) | ((part[1] as u64) << 48u64)
            | ((part[2] as u64) << 40u64) | ((part[3] as u64) << 32u64)
            | ((part[4] as u64) << 24u64) | ((part[5] as u64) << 16u64)
            | ((part[6] as u64) << 8u64) | part[7] as u64)
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(n) ==> old(self).rest() == bytes16(n) + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < 2 && final(self).rest() == old(self).rest(),
    ))]
    pub fn u16_le(&mut self) -> Result<u16, Misread> {
        match field::u16_le(&mut self.left) {
            Some(n) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let part = old(self).rest().take(2);
                    a_take_splits(old(self).rest(), 2);
                    numbers_have_one_form();
                    assert(bytes16(number16(part)) == part);
                }
                Ok(n)
            }
            None => Err(Misread::Truncated),
        }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(n) ==> old(self).rest() == bytes32(n) + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < 4 && final(self).rest() == old(self).rest(),
    ))]
    pub fn u32_le(&mut self) -> Result<u32, Misread> {
        match field::u32_le(&mut self.left) {
            Some(n) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let part = old(self).rest().take(4);
                    a_take_splits(old(self).rest(), 4);
                    numbers_have_one_form();
                    assert(bytes32(number32(part)) == part);
                }
                Ok(n)
            }
            None => Err(Misread::Truncated),
        }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(n) ==> old(self).rest() == spec_u64_to_le_bytes(n) + final(self).rest(),
        out matches Err(why) ==> why is Truncated && old(self).rest().len() < 8 && final(self).rest() == old(self).rest(),
    ))]
    pub fn u64_le(&mut self) -> Result<u64, Misread> {
        match field::u64_le(&mut self.left) {
            Some(n) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let part = old(self).rest().take(8);
                    a_take_splits(old(self).rest(), 8);
                    lemma_auto_spec_u64_to_from_le_bytes();
                    assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(part)) == part);
                }
                Ok(n)
            }
            None => Err(Misread::Truncated),
        }
    }

    /// The part of `length` bytes that `ahead` stands in front of. This reader moves behind it, or stays.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(part) ==> part@.len() == length && length <= limit && ahead.rest() == part@ + final(self).rest(),
        out matches Err(why) ==> final(self).rest() == old(self).rest()
            && refused_part(why, Some(length as int), ahead.rest().len() as int, limit as int),
    ))]
    fn part(&mut self, ahead: Reader<'a>, length: u64, limit: usize) -> Result<&'a [u8], Misread> {
        if length > limit as u64 { return Err(Misread::Limit); }
        let mut behind = ahead;
        let part = behind.take(length as usize)?;
        *self = behind;
        Ok(part)
    }

    /// The part of at most `limit` bytes behind its length in two big-endian bytes.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(part) ==> part@.len() <= limit && part@.len() <= u16::MAX
            && old(self).rest() == bytes16_be(part@.len() as u16) + part@ + final(self).rest(),
        out matches Err(why) ==> final(self).rest() == old(self).rest() && refused_part(
            why, if old(self).rest().len() < 2 { None } else { Some(number16_be(old(self).rest()) as int) },
            old(self).rest().len() - 2, limit as int),
    ))]
    pub fn prefixed16_be(&mut self, limit: usize) -> Result<&'a [u8], Misread> {
        let mut ahead = *self;
        let length = ahead.u16_be()?;
        #[cfg(verus_keep_ghost)]
        proof! { begins16_be(length, ahead.rest()); }
        let part = self.part(ahead, length as u64, limit)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(self).rest() =~= bytes16_be(length) + part@ + self.rest()); }
        Ok(part)
    }

    /// The part of at most `limit` bytes behind its length in two little-endian bytes.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(part) ==> part@.len() <= limit && part@.len() <= u16::MAX
            && old(self).rest() == bytes16(part@.len() as u16) + part@ + final(self).rest(),
        out matches Err(why) ==> final(self).rest() == old(self).rest() && refused_part(
            why, if old(self).rest().len() < 2 { None } else { Some(number16(old(self).rest()) as int) },
            old(self).rest().len() - 2, limit as int),
    ))]
    pub fn prefixed16_le(&mut self, limit: usize) -> Result<&'a [u8], Misread> {
        let mut ahead = *self;
        let length = ahead.u16_le()?;
        #[cfg(verus_keep_ghost)]
        proof! { begins16(length, ahead.rest()); }
        let part = self.part(ahead, length as u64, limit)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(self).rest() =~= bytes16(length) + part@ + self.rest()); }
        Ok(part)
    }

    /// The part of at most `limit` bytes behind its length in four big-endian bytes.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(part) ==> part@.len() <= limit && part@.len() <= u32::MAX
            && old(self).rest() == big_endian::bytes32(part@.len() as u32) + part@ + final(self).rest(),
        out matches Err(why) ==> final(self).rest() == old(self).rest() && refused_part(
            why, if old(self).rest().len() < 4 { None } else { Some(big_endian::value32(old(self).rest()) as int) },
            old(self).rest().len() - 4, limit as int),
    ))]
    pub fn prefixed32_be(&mut self, limit: usize) -> Result<&'a [u8], Misread> {
        let mut ahead = *self;
        let length = ahead.u32_be()?;
        #[cfg(verus_keep_ghost)]
        proof! { begins32_be(length, ahead.rest()); }
        let part = self.part(ahead, length as u64, limit)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(self).rest() =~= big_endian::bytes32(length) + part@ + self.rest()); }
        Ok(part)
    }

    /// The part of at most `limit` bytes behind its length in eight big-endian bytes.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(part) ==> part@.len() <= limit && part@.len() <= u64::MAX
            && old(self).rest() == big_endian::bytes(part@.len() as u64) + part@ + final(self).rest(),
        out matches Err(why) ==> final(self).rest() == old(self).rest() && refused_part(
            why, if old(self).rest().len() < 8 { None } else { Some(big_endian::value(old(self).rest()) as int) },
            old(self).rest().len() - 8, limit as int),
    ))]
    pub fn prefixed64_be(&mut self, limit: usize) -> Result<&'a [u8], Misread> {
        let mut ahead = *self;
        let length = ahead.u64_be()?;
        #[cfg(verus_keep_ghost)]
        proof! { begins64_be(length, ahead.rest()); }
        let part = self.part(ahead, length, limit)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(self).rest() =~= big_endian::bytes(length) + part@ + self.rest()); }
        Ok(part)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_is_read_in_the_order_that_its_name_says() {
        let bytes: Vec<u8> = (1..=29).collect();
        let mut input = Reader::new(&bytes);
        assert_eq!(input.u8(), Ok(1));
        assert_eq!(input.u16_be(), Ok(0x0203));
        assert_eq!(input.u16_le(), Ok(0x0504));
        assert_eq!(input.u32_be(), Ok(0x0607_0809));
        assert_eq!(input.u32_le(), Ok(0x0d0c_0b0a));
        assert_eq!(input.u64_be(), Ok(0x0e0f_1011_1213_1415));
        assert_eq!(input.u64_le(), Ok(0x1d1c_1b1a_1918_1716));
        assert_eq!(input.finish(), Ok(()));
    }

    #[test]
    fn a_refusal_leaves_the_bytes_as_they_were() {
        let bytes = [9; 1];
        let mut input = Reader::new(&bytes);
        assert_eq!((input.u16_be(), input.u16_le()), (Err(Misread::Truncated), Err(Misread::Truncated)));
        assert_eq!((input.u32_be(), input.u32_le()), (Err(Misread::Truncated), Err(Misread::Truncated)));
        assert_eq!((input.u64_be(), input.u64_le()), (Err(Misread::Truncated), Err(Misread::Truncated)));
        assert_eq!((input.take(usize::MAX), input.array::<2>()), (Err(Misread::Truncated), Err(Misread::Truncated)));
        assert_eq!((input.left(), input.finish()), (&bytes[..], Err(Misread::Trailing)));
    }

    #[test]
    fn a_part_is_taken_with_its_length_or_not_at_all() {
        let bytes = [0, 2, 7, 8, 1, 0, 9];
        let mut input = Reader::new(&bytes);
        assert_eq!((input.prefixed16_be(1), input.left()), (Err(Misread::Limit), &bytes[..]));
        assert_eq!(input.prefixed16_be(2), Ok(&[7, 8][..]));
        assert_eq!((input.prefixed16_be(usize::MAX), input.left()), (Err(Misread::Truncated), &[1, 0, 9][..]));
        assert_eq!(input.prefixed16_le(1), Ok(&[9][..]));
        assert_eq!(Reader::new(&[0, 0, 0, 1, 5]).prefixed32_be(1), Ok(&[5][..]));
        assert_eq!(Reader::new(&[0, 0, 0, 0, 0, 0, 0, 1, 5]).prefixed64_be(1), Ok(&[5][..]));
        assert_eq!(Reader::new(&[255; 9]).prefixed64_be(usize::MAX), Err(Misread::Truncated));
    }
}
