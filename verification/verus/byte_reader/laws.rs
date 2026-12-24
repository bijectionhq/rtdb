// What a decoder that is made of the reader relies on.

use crate::big_endian::{self, heads};
use crate::byte_reader::{Misread, Reader, begins16, begins16_be, begins32, begins32_be, begins64_be, bytes16_be};
use crate::field::{bytes16, bytes32};
use vstd::{bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_to_le_bytes}, prelude::*};

verus! {

/// BYTE-READER-1: what is taken and what is left are the input, and a refusal takes nothing.
fn what_is_taken_and_what_is_left_are_the_input(bytes: &[u8], length: usize) {
    let mut input = Reader::new(bytes);
    match input.take(length) {
        Ok(part) => {
            let left = input.left();
            assert(part@ + left@ == bytes@ && part@.len() == length);
        }
        Err(_) => {
            let left = input.left();
            assert(left@ == bytes@ && bytes@.len() < length);
        }
    }
}

/// The byte that is shown is the one that is read next.
fn a_peek_shows_the_next_byte(bytes: &[u8]) {
    let mut input = Reader::new(bytes);
    let shown = input.peek();
    match input.u8() {
        Ok(byte) => {
            assert(bytes@[0] == byte);
            assert(shown == Some(byte));
        }
        Err(_) => { assert(shown is None); }
    }
}

/// BYTE-READER-2: a number is read as the one that was written, whatever follows, in both byte orders.
fn written_numbers_are_read(
    bytes: &[u8], a: Ghost<u8>, b: Ghost<u16>, c: Ghost<u16>, d: Ghost<u32>, e: Ghost<u32>, rest: Ghost<Seq<u8>>,
)
    requires bytes@ == seq![a@] + (bytes16_be(b@) + (bytes16(c@) + (big_endian::bytes32(d@) + (bytes32(e@) + rest@)))),
{
    let mut input = Reader::new(bytes);
    let ghost after_a = bytes16_be(b@) + (bytes16(c@) + (big_endian::bytes32(d@) + (bytes32(e@) + rest@)));
    let read = input.u8();
    assert(read is Ok);
    proof { heads(seq![a@], seq![read->Ok_0], after_a, input.rest()); }
    assert(seq![a@][0] == seq![read->Ok_0][0]);
    assert(read == Ok::<u8, Misread>(a@));

    let ghost after_b = bytes16(c@) + (big_endian::bytes32(d@) + (bytes32(e@) + rest@));
    proof { begins16_be(b@, after_b); }
    let read = input.u16_be();
    assert(read is Ok);
    proof {
        begins16_be(read->Ok_0, input.rest());
        heads(bytes16_be(b@), bytes16_be(read->Ok_0), after_b, input.rest());
    }
    assert(read == Ok::<u16, Misread>(b@));

    let ghost after_c = big_endian::bytes32(d@) + (bytes32(e@) + rest@);
    proof { begins16(c@, after_c); }
    let read = input.u16_le();
    assert(read is Ok);
    proof {
        begins16(read->Ok_0, input.rest());
        heads(bytes16(c@), bytes16(read->Ok_0), after_c, input.rest());
    }
    assert(read == Ok::<u16, Misread>(c@));

    let ghost after_d = bytes32(e@) + rest@;
    proof { begins32_be(d@, after_d); }
    let read = input.u32_be();
    assert(read is Ok);
    proof {
        begins32_be(read->Ok_0, input.rest());
        heads(big_endian::bytes32(d@), big_endian::bytes32(read->Ok_0), after_d, input.rest());
    }
    assert(read == Ok::<u32, Misread>(d@));

    proof { begins32(e@, rest@); }
    let read = input.u32_le();
    assert(read is Ok);
    proof {
        begins32(read->Ok_0, input.rest());
        heads(bytes32(e@), bytes32(read->Ok_0), rest@, input.rest());
    }
    assert(read == Ok::<u32, Misread>(e@));
    assert(input.rest() == rest@);
}

/// The same for the numbers of eight bytes.
fn written_long_numbers_are_read(bytes: &[u8], a: Ghost<u64>, b: Ghost<u64>, rest: Ghost<Seq<u8>>)
    requires bytes@ == big_endian::bytes(a@) + (spec_u64_to_le_bytes(b@) + rest@),
{
    let mut input = Reader::new(bytes);
    let ghost after_a = spec_u64_to_le_bytes(b@) + rest@;
    proof { begins64_be(a@, after_a); }
    let read = input.u64_be();
    assert(read is Ok);
    proof {
        begins64_be(read->Ok_0, input.rest());
        heads(big_endian::bytes(a@), big_endian::bytes(read->Ok_0), after_a, input.rest());
    }
    assert(read == Ok::<u64, Misread>(a@));

    proof { lemma_auto_spec_u64_to_from_le_bytes(); }
    assert(spec_u64_to_le_bytes(b@).len() == 8);
    let read = input.u64_le();
    assert(read is Ok);
    proof {
        assert(spec_u64_to_le_bytes(read->Ok_0).len() == 8);
        heads(spec_u64_to_le_bytes(b@), spec_u64_to_le_bytes(read->Ok_0), rest@, input.rest());
    }
    assert(read == Ok::<u64, Misread>(b@));
    assert(input.rest() == rest@);
}

/// BYTE-READER-3: a part is read back behind its length exactly where the limit admits it, and is refused whole elsewhere.
fn a_written_part_is_read_within_its_limit(bytes: &[u8], part: Ghost<Seq<u8>>, rest: Ghost<Seq<u8>>, limit: usize)
    requires part@.len() <= u16::MAX, bytes@ == bytes16_be(part@.len() as u16) + (part@ + rest@),
{
    let mut input = Reader::new(bytes);
    proof { begins16_be(part@.len() as u16, part@ + rest@); }
    match input.prefixed16_be(limit) {
        Ok(read) => {
            proof {
                let length = read@.len() as u16;
                let behind = read@ + input.rest();
                assert(bytes@ =~= bytes16_be(length) + behind);
                begins16_be(length, behind);
                heads(bytes16_be(part@.len() as u16), bytes16_be(length), part@ + rest@, behind);
                heads(part@, read@, rest@, input.rest());
            }
            assert(read@ == part@ && input.rest() == rest@ && part@.len() <= limit);
        }
        Err(why) => {
            assert(why is Limit && part@.len() > limit);
            assert(input.rest() == bytes@);
        }
    }
}

/// BYTE-READER-4: only a reader that has nothing left finishes. So bytes that a decoder accepts are the encodings of what it
/// read, one behind the other, and nothing else.
fn accepted_bytes_are_the_encodings_of_what_was_read(bytes: &[u8]) {
    let mut input = Reader::new(bytes);
    if let Ok(first) = input.u32_be() {
        if let Ok(second) = input.u16_le() {
            if input.finish().is_ok() {
                assert(bytes@ =~= big_endian::bytes32(first) + bytes16(second));
            }
        }
    }
}

}
