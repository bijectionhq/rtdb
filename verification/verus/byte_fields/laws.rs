// What a decoder built from the shipped readers may rely on: a field that was written is read back with the bytes after
// it untouched, and fields split the input without a gap or an overlap.

use crate::big_endian;
use crate::field::{a_part_is_taken, be_number, prefixed, bytes32, numbers_have_one_form, prefixed_field, put_u32, put_u64, taken, u32_le, u64_le};
use vstd::bytes::*;
use vstd::prelude::*;

verus! {

/// Equal manifest headers recover the same cell and the same number of following name bytes.
fn manifest_headers(left: Option<(u64, u64)>, right: Option<(u64, u64)>, a: usize, b: usize) {
    let first = crate::header::frame(left, a);
    let second = crate::header::frame(right, b);
    assert(first == second ==> left == right && a == b);
}

/// Two different lengths have the same prefix precisely when both reach the saturation point.
fn rendezvous_words(short: usize, long: usize) -> (out: ([u8; 4], [u8; 4]))
    requires short < long,
    ensures
        (out.0@ == out.1@) <==> short >= u32::MAX,
        short < u32::MAX ==> big_endian::value32(out.0@) < big_endian::value32(out.1@),
{
    (crate::prefix::length_prefix(short), crate::prefix::length_prefix(long))
}

/// Two written numbers are read back in order.
fn numbers_read_back(input: &[u8], first: Ghost<u32>, second: Ghost<u64>, rest: Ghost<Seq<u8>>)
    requires input@ == bytes32(first@) + (spec_u64_to_le_bytes(second@) + rest@),
{
    proof {
        numbers_have_one_form();
        lemma_auto_spec_u64_to_from_le_bytes();
        a_part_is_taken(bytes32(first@), spec_u64_to_le_bytes(second@) + rest@);
        a_part_is_taken(spec_u64_to_le_bytes(second@), rest@);
    }
    let mut cursor = input;
    let read = u32_le(&mut cursor);
    assert(read == Some(first@));
    let next = u64_le(&mut cursor);
    assert(next == Some(second@));
    assert(cursor@ == rest@);
}

/// Two numbers that are written are read back in order.
fn written_numbers_are_read(first: u32, second: u64) {
    let mut out: Vec<u8> = Vec::new();
    put_u32(&mut out, first);
    put_u64(&mut out, second);
    proof { assert(out@ =~= bytes32(first) + (spec_u64_to_le_bytes(second) + Seq::empty())); }
    numbers_read_back(out.as_slice(), Ghost(first), Ghost(second), Ghost(Seq::empty()));
}

/// A field written behind its length is read back, and the next one starts right after it.
pub proof fn a_prefixed_field_reads_back(length: u32, field: Seq<u8>, rest: Seq<u8>)
    requires length == field.len(),
    ensures prefixed_field(big_endian::bytes32(length) + field + rest) == Some((field, rest)),
{
    big_endian::value_bytes32(length);
    assert(be_number(big_endian::bytes32(length)) == length);
    assert(big_endian::bytes32(length) + field + rest =~= big_endian::bytes32(length) + (field + rest));
    a_part_is_taken(big_endian::bytes32(length), field + rest);
    a_part_is_taken(field, rest);
}

}
