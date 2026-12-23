//! The one reader of fixed-width fields from bytes that are not trusted yet.
//!
//! A reader takes the next bytes and leaves the rest. Where fewer bytes are left than a field needs, it answers nothing
//! and the cursor stays where it was, so a truncated input never reads past its end and never yields half a field.
//! Numbers are little-endian, except the length in front of a [`prefixed`] field. The owner of the bytes says what a
//! missing field means, in its own error.
//!
//! [`span`] is the same rule for a field that names its own place: a start and a length that were read become a range
//! only where they lie inside the bytes.
//! `verification/verus/byte_fields` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use vstd::bytes::{spec_u16_from_le_bytes, spec_u32_from_le_bytes, spec_u64_from_le_bytes};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first `width` bytes of `input` and the bytes after them, or nothing where fewer are left.
pub open spec fn taken(input: Seq<u8>, width: int) -> Option<(Seq<u8>, Seq<u8>)> {
    if 0 <= width <= input.len() { Some((input.take(width), input.skip(width))) } else { None }
}

/// The number in four big-endian bytes.
pub open spec fn be_number(field: Seq<u8>) -> u32 {
    ((field[0] as u32) << 24u32) | ((field[1] as u32) << 16u32) | ((field[2] as u32) << 8u32) | field[3] as u32
}

/// A field behind its length in four big-endian bytes, and the bytes after it.
pub open spec fn prefixed_field(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match taken(input, 4) {
        Some((length, rest)) => taken(rest, be_number(length) as int),
        None => None,
    }
}

}

/// The next `width` bytes.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(head) ==> taken((*old(input))@, width as int) == Some((head@, (*final(input))@)),
    out is None ==> taken((*old(input))@, width as int) is None && *final(input) == *old(input),
))]
pub fn take<'a>(input: &mut &'a [u8], width: usize) -> Option<&'a [u8]> {
    let whole: &'a [u8] = *input;
    match whole.split_at_checked(width) {
        Some((head, rest)) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(head@ =~= whole@.take(width as int));
                assert(rest@ =~= whole@.skip(width as int));
            }
            *input = rest;
            Some(head)
        }
        None => None,
    }
}

/// The next `N` bytes, copied.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(field) ==> taken((*old(input))@, N as int) == Some((field@, (*final(input))@)),
    out is None ==> taken((*old(input))@, N as int) is None && *final(input) == *old(input),
))]
pub fn array<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    match take(input, N) {
        Some(head) => {
            let mut field = [0u8; N];
            field.copy_from_slice(head);
            Some(field)
        }
        None => None,
    }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> taken((*old(input))@, 2) matches Some((field, rest))
        && n == spec_u16_from_le_bytes(field) && rest == (*final(input))@,
    out is None ==> taken((*old(input))@, 2) is None && *final(input) == *old(input),
))]
pub fn u16_le(input: &mut &[u8]) -> Option<u16> {
    match array::<2>(input) { Some(field) => Some(u16::from_le_bytes(field)), None => None }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> taken((*old(input))@, 4) matches Some((field, rest))
        && n == spec_u32_from_le_bytes(field) && rest == (*final(input))@,
    out is None ==> taken((*old(input))@, 4) is None && *final(input) == *old(input),
))]
pub fn u32_le(input: &mut &[u8]) -> Option<u32> {
    match array::<4>(input) { Some(field) => Some(u32::from_le_bytes(field)), None => None }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> taken((*old(input))@, 8) matches Some((field, rest))
        && n == spec_u64_from_le_bytes(field) && rest == (*final(input))@,
    out is None ==> taken((*old(input))@, 8) is None && *final(input) == *old(input),
))]
pub fn u64_le(input: &mut &[u8]) -> Option<u64> {
    match array::<8>(input) { Some(field) => Some(u64::from_le_bytes(field)), None => None }
}

/// The next field behind its big-endian length. A length that the input does not hold takes nothing, its own four bytes
/// included.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(field) ==> prefixed_field((*old(input))@) == Some((field@, (*final(input))@)),
    out is None ==> prefixed_field((*old(input))@) is None && *final(input) == *old(input),
))]
pub fn prefixed<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let mut ahead: &'a [u8] = *input;
    let length = match array::<4>(&mut ahead) {
        Some(b) => ((b[0] as u32) << 24u32) | ((b[1] as u32) << 16u32) | ((b[2] as u32) << 8u32) | b[3] as u32,
        None => return None,
    };
    match take(&mut ahead, length as usize) {
        Some(field) => {
            *input = ahead;
            Some(field)
        }
        None => None,
    }
}

/// Why a start and a length are no range of the bytes.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Misfit {
    /// Their sum is no `usize`.
    Overflow,
    Outside,
}

/// The range of `length` bytes from `start`, where it lies inside `total` bytes.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> start + length <= total,
    out matches Ok(range) ==> range.start == start && range.end == start + length,
    out matches Err(why) ==> (why is Overflow <==> start + length > usize::MAX),
))]
pub fn span(start: usize, length: usize, total: usize) -> Result<Range<usize>, Misfit> {
    match start.checked_add(length) {
        Some(end) => if end <= total { Ok(start..end) } else { Err(Misfit::Outside) },
        None => Err(Misfit::Overflow),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_field_is_read_whole_or_not_at_all() {
        let bytes: Vec<u8> = (1..=15).collect();
        let mut input = bytes.as_slice();
        assert_eq!(u16_le(&mut input), Some(0x0201));
        assert_eq!(u32_le(&mut input), Some(0x0605_0403));
        assert_eq!(u64_le(&mut input), Some(0x0e0d_0c0b_0a09_0807));
        assert_eq!((u16_le(&mut input), input), (None, &[15][..]));
        assert_eq!((take(&mut input, usize::MAX), input), (None, &[15][..]));
        assert_eq!((array::<1>(&mut input), input), (Some([15]), &[][..]));
        assert_eq!(take(&mut input, 0), Some(&[][..]));
    }

    #[test]
    fn a_span_lies_inside_its_bytes() {
        assert_eq!(span(3, 4, 7), Ok(3..7));
        assert_eq!(span(7, 0, 7), Ok(7..7));
        assert_eq!(span(4, 4, 7), Err(Misfit::Outside));
        assert_eq!(span(usize::MAX, 0, 7), Err(Misfit::Outside));
        assert_eq!(span(usize::MAX, 1, 7), Err(Misfit::Overflow));
    }

    #[test]
    fn a_length_past_the_input_takes_not_even_itself() {
        let mut input: &[u8] = &[0, 0, 0, 2, 7, 8, 0, 0, 0, 0, 1, 0, 0, 0, 9];
        assert_eq!(prefixed(&mut input), Some(&[7, 8][..]));
        assert_eq!(prefixed(&mut input), Some(&[][..]));
        assert_eq!((prefixed(&mut input), input), (None, &[1, 0, 0, 0, 9][..]));
    }
}
