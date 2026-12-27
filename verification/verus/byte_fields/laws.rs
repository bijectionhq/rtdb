// What a decoder built from the shipped readers may rely on: a field that was written is read back with the bytes after
// it untouched, and fields split the input without a gap or an overlap.

use crate::big_endian;
use crate::optional::{Root, root_bytes};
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

/// M59 for a kept vote entry, including every byte after the entry.
fn held_votes_round_trip(segment: [u8; 16], last: u64, votes: &[u8], suffix: &[u8])
    -> (out: Option<([u8; 16], u64)>)
    requires votes@.len() <= u32::MAX,
    ensures out == Some((segment, last)),
{
    let mut bytes = Vec::new();
    crate::entry::append(&mut bytes, segment, last, votes);
    crate::field::put(&mut bytes, suffix);
    proof {
        assert(bytes@ =~= crate::entry::wire(segment@, last, votes@) + suffix@);
        assert(bytes@.take(16) =~= segment@);
        assert(bytes@.skip(16).take(8) =~= big_endian::bytes(last));
        assert(bytes@.skip(24).take(4) =~= big_endian::bytes32(votes@.len() as u32));
        big_endian::value_bytes(last);
        big_endian::value_bytes32(votes@.len() as u32);
        assert(big_endian::value(bytes@.skip(16)) == last);
        assert(crate::entry::declared(bytes@) == votes@.len());
    }
    let (id, end, payload, rest) = crate::entry::read(bytes.as_slice())?;
    proof {
        assert(segment =~= id);
        assert(bytes@.skip(28).take(votes@.len() as int) =~= votes@);
        assert(bytes@.skip(28).take(votes@.len() as int) =~= payload@);
        assert(payload@ == votes@);
        assert(rest@ =~= bytes@.skip(28 + votes@.len() as int));
        assert(rest@ =~= suffix@);
    }
    Some((id, end))
}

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

/// M59 for the two bounded deadline fields, including every byte of the next section.
fn deadline_pair_round_trip(slots: Root, fired: Root, other: u16, suffix: &[u8]) -> (out: Option<(Root, Root)>)
    requires other & 24u16 == 0,
    ensures out == Some((slots, fired)),
{
    let mut wire = Vec::new();
    let mask = crate::optional::write_deadlines(&mut wire, slots, fired);
    let flags = other | mask;
    crate::field::put(&mut wire, suffix);
    proof {
        assert(other & 24u16 == 0 && (mask == 0 || mask == 8 || mask == 16 || mask == 24)
            ==> ((other | mask) & !24u16 == other
                && ((other | mask) & 8u16 != 0) == (mask == 8 || mask == 24)
                && ((other | mask) & 16u16 != 0) == (mask == 16 || mask == 24))) by (bit_vector);
        assert(flags & !24u16 == other);
        assert((flags & 8u16 != 0) == slots.is_some());
        assert((flags & 16u16 != 0) == fired.is_some());
        assert(wire@ =~= root_bytes(slots) + root_bytes(fired) + suffix@);
    }
    let mut cursor = wire.as_slice();
    let (open, done) = crate::optional::read_deadlines(&mut cursor, flags)?;
    proof {
        let first = root_bytes(slots);
        let second = root_bytes(fired);
        let a = root_bytes(open);
        let b = root_bytes(done);
        assert(first.len() == a.len() && second.len() == b.len());
        assert(wire@ =~= first + (second + suffix@));
        assert(wire@ =~= a + (b + cursor@));
        a_part_is_taken(first, second + suffix@);
        a_part_is_taken(a, b + cursor@);
        assert(first == a && second + suffix@ == b + cursor@);
        a_part_is_taken(second, suffix@);
        a_part_is_taken(b, cursor@);
        assert(second == b && cursor@ == suffix@);
        if let (Some(left), Some(right)) = (slots, open) { assert(left =~= right); }
        if let (Some(left), Some(right)) = (fired, done) { assert(left =~= right); }
    }
    Some((open, done))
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
