// What a decoder built from the shipped readers may rely on: a field that was written is read back with the bytes after
// it untouched, and fields split the input without a gap or an overlap.

use crate::field::{a_part_is_taken, be_number, prefixed, bytes32, numbers_have_one_form, prefixed_field, put_u32, put_u64, taken, u32_le, u64_le};
use vstd::bytes::*;
use vstd::prelude::*;

verus! {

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

pub open spec fn be_bytes(n: u32) -> Seq<u8> {
    seq![(n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8]
}

/// A field written behind its length is read back, and the next one starts right after it.
pub proof fn a_prefixed_field_reads_back(length: u32, field: Seq<u8>, rest: Seq<u8>)
    requires length == field.len(),
    ensures prefixed_field(be_bytes(length) + field + rest) == Some((field, rest)),
{
    assert((((length >> 24u32) as u8 as u32) << 24u32) | (((length >> 16u32) as u8 as u32) << 16u32)
        | (((length >> 8u32) as u8 as u32) << 8u32) | (length as u8 as u32) == length) by (bit_vector);
    assert(be_number(be_bytes(length)) == length);
    assert(be_bytes(length) + field + rest =~= be_bytes(length) + (field + rest));
    a_part_is_taken(be_bytes(length), field + rest);
    a_part_is_taken(field, rest);
}

}
