// What a decoder built from the shipped readers may rely on: a field that was written is read back with the bytes after
// it untouched, and fields split the input without a gap or an overlap.

use crate::big_endian;
use crate::field::{a_part_is_taken, be_number, prefixed, bytes32, numbers_have_one_form, prefixed_field, put_u32, put_u64, taken, u32_le, u64_le};
use vstd::bytes::*;
use vstd::prelude::*;

verus! {

/// An inline tag consumes exactly one optional field before an arbitrary suffix.
fn tagged_round_trip<const N: usize>(value: Option<[u8; N]>, suffix: &[u8]) -> (out: (Option<Option<[u8; N]>>, usize))
    ensures out.0 == Some(value), out.1 == suffix@.len(),
{
    let mut wire = Vec::new();
    crate::optional::put_optional(&mut wire, value);
    crate::field::put(&mut wire, suffix);
    let mut cursor = wire.as_slice();
    let read = crate::optional::read_optional::<N>(&mut cursor);
    proof {
        assert(wire@ =~= crate::optional::tagged(value) + suffix@);
        match value {
            None => {
                assert(wire@[0] == 0);
                assert(read == Some(None::<[u8; N]>));
                assert(cursor@ =~= wire@.skip(1));
                assert(cursor@ =~= suffix@);
            }
            Some(expected) => {
                assert(wire@[0] == 1);
                assert(read is Some && read != Some(None::<[u8; N]>));
                if let Some(Some(actual)) = read {
                    assert(wire@.skip(1).take(N as int) =~= expected@);
                    assert(wire@.skip(1).take(N as int) =~= actual@);
                    assert(expected =~= actual);
                    assert(cursor@ =~= wire@.skip(1 + N));
                    assert(cursor@ =~= suffix@);
                }
            }
        }
    }
    (read, cursor.len())
}

/// A fresh bit of the bounded layout leaves every other flag and the following bytes alone.
fn flagged_round_trip<const N: usize>(value: Option<[u8; N]>, before: u16, flag: u16, suffix: &[u8])
    -> (out: (Option<Option<[u8; N]>>, usize, u16))
    requires flag != 0, before & flag == 0,
    ensures out.0 == Some(value), out.1 == suffix@.len(), out.2 & !flag == before,
{
    let mut wire = Vec::new();
    let mut flags = before;
    crate::optional::write(&mut wire, &mut flags, flag, value);
    crate::field::put(&mut wire, suffix);
    let mut cursor = wire.as_slice();
    let read = crate::optional::optional::<N>(&mut cursor, flags, flag);
    proof {
        assert((before | flag) & flag == flag) by (bit_vector);
        assert(before & flag == 0 ==> (before | flag) & !flag == before && before & !flag == before) by (bit_vector);
        if let Some(expected) = value {
            assert(wire@ =~= expected@ + suffix@);
            assert(read is Some && read != Some(None::<[u8; N]>));
            if let Some(Some(actual)) = read {
                a_part_is_taken(actual@, cursor@);
                a_part_is_taken(expected@, suffix@);
                assert(expected@ == actual@);
                assert(expected =~= actual);
            }
        } else {
            assert(wire@ =~= suffix@);
        }
        assert(cursor@ == suffix@);
    }
    (read, cursor.len(), flags)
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
