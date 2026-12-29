// What a decoder and an encoder of a signed statement rely on.

use crate::cbor::*;
use vstd::prelude::*;

verus! {

/// CBOR-ITEMS-1: an item is read as the one that was written, whatever follows it.
fn a_written_number_is_read(bytes: &[u8], n: Ghost<u64>, tail: Ghost<Seq<u8>>)
    requires bytes@ == begun(Kind::Unsigned, n@, tail@),
{
    let mut input = Reader::new(bytes);
    let read = input.u64();
    assert(bytes@ == begun(Kind::Unsigned, n@ as u64, tail@));
    assert(read is Some);
    proof { one_head(Kind::Unsigned, n@, tail@, read->0, input.rest()); }
    assert(read == Some(n@) && input.rest() == tail@);
}

/// A number that is too large for its reader is refused, not cut.
fn a_number_past_the_width_is_refused(bytes: &[u8], n: Ghost<u64>, tail: Ghost<Seq<u8>>)
    requires bytes@ == begun(Kind::Unsigned, n@, tail@), n@ > u8::MAX,
{
    let mut input = Reader::new(bytes);
    let read = input.u8();
    proof { if read is Some { one_head(Kind::Unsigned, n@, tail@, read->0 as u64, input.rest()); } }
    assert(read is None && input.rest() == bytes@);
}

fn a_written_signed_number_is_read(bytes: &[u8], n: Ghost<i64>, tail: Ghost<Seq<u8>>)
    requires bytes@ == begun_whole(n@, tail@),
{
    let mut input = Reader::new(bytes);
    let read = input.i64();
    assert(bytes@ == begun_whole(n@ as i64, tail@));
    assert(read is Some);
    proof { one_whole(n@, tail@, read->0, input.rest()); }
    assert(read == Some(n@) && input.rest() == tail@);
}

fn a_written_byte_string_is_read(bytes: &[u8], part: Ghost<Seq<u8>>, tail: Ghost<Seq<u8>>)
    requires bytes@ == carried(Kind::Bytes, part@, tail@), part@.len() <= u64::MAX,
{
    let mut input = Reader::new(bytes);
    let read = input.bytes();
    assert(read is Some);
    assert(read->0.len() == read->0@.len());
    proof { one_part(Kind::Bytes, part@, tail@, read->0@, input.rest()); }
    assert(read->0@ == part@ && input.rest() == tail@);
}

/// CBOR-ITEMS-2: a list that is read has room for its items, and a written one with room is read.
fn a_list_claims_what_can_follow(bytes: &[u8], items: Ghost<u64>, tail: Ghost<Seq<u8>>)
    requires bytes@ == begun(Kind::List, items@, tail@),
{
    let mut input = Reader::new(bytes);
    let read = input.array();
    proof { if read is Some { one_head(Kind::List, items@, tail@, read->0, input.rest()); } }
    assert(read is Some <==> items@ <= tail@.len());
    assert(read is Some ==> read == Some(items@));
}

/// CBOR-ITEMS-3: the bytes that a decoder accepts to their end are the bytes that its value is written as.
fn accepted_bytes_are_what_would_be_written(bytes: &[u8]) {
    let mut input = Reader::new(bytes);
    if let Some(items) = input.array() {
        if let Some(number) = input.i64() {
            if let Some(part) = input.bytes() {
                if let Some(value) = input.bool() {
                    if input.finished() {
                        let mut output = Writer::default();
                        output.array(items).i64(number).bytes(part).bool(value);
                        let again = output.finish();
                        assert(again@ =~= bytes@);
                    }
                }
            }
        }
    }
}

/// An absent value takes its null, and any other item is left for its reader.
fn an_absent_value_is_told_from_a_present_one(bytes: &[u8], n: Ghost<u64>, tail: Ghost<Seq<u8>>)
    requires bytes@ == begun(Kind::Unsigned, n@, tail@),
{
    let mut input = Reader::new(bytes);
    proof { a_head_shows_its_number(Kind::Unsigned, n@, tail@); }
    let absent = input.absent();
    assert(absent == Some(false) && input.rest() == bytes@);
}

}
