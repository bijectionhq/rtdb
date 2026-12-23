// What a decoder built from the shipped readers may rely on: a field that was written is read back with the bytes after
// it untouched, and fields split the input without a gap or an overlap.

use crate::field::{be_number, prefixed, prefixed_field, taken, u32_le, u64_le};
use vstd::bytes::*;
use vstd::prelude::*;

verus! {

/// A field in front of `rest` is taken whole, and `rest` is what is left.
pub proof fn a_written_field_is_taken(field: Seq<u8>, rest: Seq<u8>)
    ensures taken(field + rest, field.len() as int) == Some((field, rest)),
{
    assert((field + rest).take(field.len() as int) =~= field);
    assert((field + rest).skip(field.len() as int) =~= rest);
}

/// The two parts of a take are the input.
pub proof fn a_take_splits_its_input(input: Seq<u8>, width: int)
    ensures
        taken(input, width) matches Some((field, rest)) ==> field + rest == input && field.len() == width,
        taken(input, width) is None <==> !(0 <= width <= input.len()),
{
    if 0 <= width <= input.len() { assert(input.take(width) + input.skip(width) =~= input); }
}

/// Two written numbers are read back in order.
fn numbers_read_back(input: &[u8], first: Ghost<u32>, second: Ghost<u64>, rest: Ghost<Seq<u8>>)
    requires input@ == spec_u32_to_le_bytes(first@) + (spec_u64_to_le_bytes(second@) + rest@),
{
    proof {
        lemma_auto_spec_u32_to_from_le_bytes();
        lemma_auto_spec_u64_to_from_le_bytes();
        a_written_field_is_taken(spec_u32_to_le_bytes(first@), spec_u64_to_le_bytes(second@) + rest@);
        a_written_field_is_taken(spec_u64_to_le_bytes(second@), rest@);
    }
    let mut cursor = input;
    let read = u32_le(&mut cursor);
    assert(read == Some(first@));
    let next = u64_le(&mut cursor);
    assert(next == Some(second@));
    assert(cursor@ == rest@);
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
    a_written_field_is_taken(be_bytes(length), field + rest);
    a_written_field_is_taken(field, rest);
}

}
