//! The one reader of fixed-width fields from bytes that are not trusted yet, and the writer of the same fields.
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
use vstd::bytes::{spec_u64_from_le_bytes, spec_u64_to_le_bytes, spec_u64_to_le_bytes_open, spec_u64_to_le_bytes_to_open};
#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::mul::lemma_mul_equality_converse, prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

/// The first `width` bytes of `input` and the bytes after them, or nothing where fewer are left.
pub open spec fn taken(input: Seq<u8>, width: int) -> Option<(Seq<u8>, Seq<u8>)> {
    if 0 <= width <= input.len() { Some((input.take(width), input.skip(width))) } else { None }
}

pub proof fn a_part_is_taken(part: Seq<u8>, rest: Seq<u8>)
    ensures taken(part + rest, part.len() as int) == Some((part, rest)),
{
    assert((part + rest).take(part.len() as int) =~= part);
    assert((part + rest).skip(part.len() as int) =~= rest);
}

pub proof fn a_take_splits(input: Seq<u8>, width: int)
    ensures taken(input, width) matches Some((part, rest)) ==> part + rest == input && part.len() == width,
{
    if 0 <= width <= input.len() { assert(input.take(width) + input.skip(width) =~= input); }
}

/// The number in two little-endian bytes.
pub open spec fn number16(field: Seq<u8>) -> u16 { (field[0] as u16) | ((field[1] as u16) << 8u16) }

/// The number in four little-endian bytes.
pub open spec fn number32(field: Seq<u8>) -> u32 {
    (field[0] as u32) | ((field[1] as u32) << 8u32) | ((field[2] as u32) << 16u32) | ((field[3] as u32) << 24u32)
}

pub open spec fn bytes16(n: u16) -> Seq<u8> { seq![(n & 255) as u8, ((n >> 8u16) & 255) as u8] }

pub open spec fn bytes32(n: u32) -> Seq<u8> {
    seq![(n & 255) as u8, ((n >> 8u32) & 255) as u8, ((n >> 16u32) & 255) as u8, ((n >> 24u32) & 255) as u8]
}

/// A number and its bytes name each other.
pub proof fn numbers_have_one_form()
    ensures
        forall|n: u16| (#[trigger] bytes16(n)).len() == 2 && number16(bytes16(n)) == n,
        forall|n: u32| (#[trigger] bytes32(n)).len() == 4 && number32(bytes32(n)) == n,
        forall|field: Seq<u8>| field.len() == 2 ==> #[trigger] bytes16(number16(field)) == field,
        forall|field: Seq<u8>| field.len() == 4 ==> #[trigger] bytes32(number32(field)) == field,
{
    assert forall|n: u16| (#[trigger] bytes16(n)).len() == 2 && number16(bytes16(n)) == n by {
        assert(n & 255 < 256 && (n >> 8u16) & 255 < 256) by (bit_vector);
        assert(n == (n & 255) | (((n >> 8u16) & 255) << 8u16)) by (bit_vector);
    }
    assert forall|n: u32| (#[trigger] bytes32(n)).len() == 4 && number32(bytes32(n)) == n by {
        assert(n & 255 < 256 && (n >> 8u32) & 255 < 256 && (n >> 16u32) & 255 < 256 && (n >> 24u32) & 255 < 256)
            by (bit_vector);
        assert(n == (n & 255) | (((n >> 8u32) & 255) << 8u32) | (((n >> 16u32) & 255) << 16u32)
            | (((n >> 24u32) & 255) << 24u32)) by (bit_vector);
    }
    assert forall|field: Seq<u8>| field.len() == 2 implies #[trigger] bytes16(number16(field)) == field by {
        let n = number16(field);
        let (a, b) = (field[0] as u16, field[1] as u16);
        assert(n == a | (b << 8u16) && a < 256 && b < 256 ==> a == n & 255 && b == (n >> 8u16) & 255) by (bit_vector);
        assert(bytes16(n) =~= field);
    }
    assert forall|field: Seq<u8>| field.len() == 4 implies #[trigger] bytes32(number32(field)) == field by {
        let n = number32(field);
        let (a, b, c, d) = (field[0] as u32, field[1] as u32, field[2] as u32, field[3] as u32);
        assert(n == a | (b << 8u32) | (c << 16u32) | (d << 24u32) && a < 256 && b < 256 && c < 256 && d < 256 ==>
            a == n & 255 && b == (n >> 8u32) & 255 && c == (n >> 16u32) & 255 && d == (n >> 24u32) & 255) by (bit_vector);
        assert(bytes32(n) =~= field);
    }
}

/// Entries one behind the other.
pub open spec fn joined(entries: Seq<Seq<u8>>) -> Seq<u8>
    decreases entries.len(),
{
    if entries.len() == 0 { Seq::empty() } else { joined(entries.drop_last()) + entries.last() }
}

pub open spec fn each_has(entries: Seq<Seq<u8>>, width: int) -> bool {
    forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).len() == width
}

/// The next entry stands behind those before it.
pub proof fn one_more_entry(entries: Seq<Seq<u8>>, next: Seq<u8>)
    ensures joined(entries.push(next)) == joined(entries) + next,
{
    reveal(joined);
    assert(entries.push(next).drop_last() =~= entries);
    assert(entries.push(next).last() == next);
}

pub proof fn joined_length(entries: Seq<Seq<u8>>, width: int)
    requires each_has(entries, width),
    ensures joined(entries).len() == width * entries.len(),
    decreases entries.len(),
{
    reveal(joined);
    let count = entries.len() as int;
    if count == 0 {
        assert(width * count == 0) by (nonlinear_arith) requires count == 0;
    } else {
        let before = entries.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies (#[trigger] before[i]).len() == width by {
            assert(before[i] == entries[i]);
        }
        joined_length(before, width);
        assert(joined(entries) == joined(before) + entries.last());
        assert(width * count == width * (count - 1) + width) by (nonlinear_arith);
    }
}

/// Entries of one width are known by their bytes.
pub proof fn same_entries(a: Seq<Seq<u8>>, b: Seq<Seq<u8>>, width: int)
    requires 0 < width, each_has(a, width), each_has(b, width), joined(a) == joined(b),
    ensures a == b,
    decreases a.len(),
{
    joined_length(a, width);
    joined_length(b, width);
    lemma_mul_equality_converse(width, a.len() as int, b.len() as int);
    if a.len() > 0 {
        let (p, q) = (a.drop_last(), b.drop_last());
        assert forall|i: int| 0 <= i < p.len() implies (#[trigger] p[i]).len() == width by { assert(p[i] == a[i]); }
        assert forall|i: int| 0 <= i < q.len() implies (#[trigger] q[i]).len() == width by { assert(q[i] == b[i]); }
        joined_length(p, width);
        joined_length(q, width);
        assert(joined(a) == joined(p) + a.last()) by { reveal(joined); }
        assert(joined(b) == joined(q) + b.last()) by { reveal(joined); }
        a_part_is_taken(joined(p), a.last());
        a_part_is_taken(joined(q), b.last());
        assert(joined(p).len() == joined(q).len());
        same_entries(p, q, width);
        assert(a =~= p.push(a.last()));
        assert(b =~= q.push(b.last()));
    } else {
        assert(a =~= b);
    }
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
        && n == number16(field) && rest == (*final(input))@,
    out is None ==> taken((*old(input))@, 2) is None && *final(input) == *old(input),
))]
pub fn u16_le(input: &mut &[u8]) -> Option<u16> {
    match array::<2>(input) { Some(b) => Some((b[0] as u16) | ((b[1] as u16) << 8u16)), None => None }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> taken((*old(input))@, 4) matches Some((field, rest))
        && n == number32(field) && rest == (*final(input))@,
    out is None ==> taken((*old(input))@, 4) is None && *final(input) == *old(input),
))]
pub fn u32_le(input: &mut &[u8]) -> Option<u32> {
    match array::<4>(input) {
        Some(b) => Some((b[0] as u32) | ((b[1] as u32) << 8u32) | ((b[2] as u32) << 16u32) | ((b[3] as u32) << 24u32)),
        None => None,
    }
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

/// Writes `part` behind what `out` holds.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + part@))]
pub fn put(out: &mut Vec<u8>, part: &[u8]) {
    out.extend_from_slice(part);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + part@); }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + bytes16(n)))]
pub fn put_u16(out: &mut Vec<u8>, n: u16) {
    let bytes = [(n & 255) as u8, ((n >> 8u16) & 255) as u8];
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= bytes16(n)); }
    put(out, &bytes);
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + bytes32(n)))]
pub fn put_u32(out: &mut Vec<u8>, n: u32) {
    let bytes = [(n & 255) as u8, ((n >> 8u32) & 255) as u8, ((n >> 16u32) & 255) as u8, ((n >> 24u32) & 255) as u8];
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= bytes32(n)); }
    put(out, &bytes);
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + spec_u64_to_le_bytes(n)))]
pub fn put_u64(out: &mut Vec<u8>, n: u64) {
    let bytes = [
        (n & 255) as u8, ((n >> 8u64) & 255) as u8, ((n >> 16u64) & 255) as u8, ((n >> 24u64) & 255) as u8,
        ((n >> 32u64) & 255) as u8, ((n >> 40u64) & 255) as u8, ((n >> 48u64) & 255) as u8, ((n >> 56u64) & 255) as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        spec_u64_to_le_bytes_to_open(n);
        assert(bytes@ =~= spec_u64_to_le_bytes_open(n));
    }
    put(out, &bytes);
}

/// Why a start and a length are no range of the bytes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    fn a_number_is_written_as_its_little_endian_bytes() {
        for n in [0, 1, 0x80, 0x0102_0304_0506_0708, 0xfffe_fdfc_fbfa_f9f8, u64::MAX] {
            let mut out = vec![7];
            put_u16(&mut out, n as u16);
            put_u32(&mut out, n as u32);
            put_u64(&mut out, n);
            assert_eq!(out, [&[7][..], &(n as u16).to_le_bytes(), &(n as u32).to_le_bytes(), &n.to_le_bytes()].concat());
            let mut input = &out[1..];
            assert_eq!((u16_le(&mut input), u32_le(&mut input), u64_le(&mut input)), (Some(n as u16), Some(n as u32), Some(n)));
        }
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
