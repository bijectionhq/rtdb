// What an owner of packed bits relies on.

use crate::packed_bits::PackedBits;
use crate::filter_frame::{MAX_BITS, Misread, bits_for, proper, read_filter, same_words, stored, stored_parts, write_filter};
use crate::filter_step::{admits_entry, admits_iid, mark_entry, mark_iid, same_filter};
use vstd::bytes::spec_u64_from_le_bytes;
use vstd::prelude::*;

verus! {

/// A marked bit is found, and a bit nobody marked is not.
fn a_mark_is_found(len: usize, at: usize, other: usize)
    requires at < len, other < len, at != other,
{
    let mut bits = PackedBits::new(len);
    bits.mark(at);
    let found = bits.holds(at);
    let stray = bits.holds(other);
    assert(found && !stray);
}

/// A place past the end is never held, whatever was marked.
fn nothing_is_held_past_the_end(len: usize, at: usize)
    requires at >= len,
{
    let mut bits = PackedBits::new(len);
    bits.mark(at);
    let held = bits.holds(at);
    assert(!held && bits.size() == len);
}

/// An IID that was put in a filter is admitted, whatever is put there after it. IIDs are given by their halves.
fn a_filter_never_denies_what_it_was_built_from(size: usize, first: (u64, u64), second: (u64, u64))
    requires size > 0,
{
    let mut marks = PackedBits::new(size);
    mark_entry(&mut marks, first.0, first.1);
    mark_entry(&mut marks, second.0, second.1);
    let early = admits_entry(&marks, first.0, first.1);
    let late = admits_entry(&marks, second.0, second.1);
    assert(early && late);
}

/// A filter that is written reads back with the same bits.
fn a_stored_filter_reads_back(marks: &PackedBits) -> (out: Result<PackedBits, Misread>)
    requires marks.well(), 1 <= marks.size() <= MAX_BITS,
    ensures
        out is Ok,
        out matches Ok(restored) ==> restored.well() && restored.size() == marks.size()
            && restored.packed() == marks.packed(),
{
    let bytes = write_filter(marks);
    let read = read_filter(bytes.as_slice());
    proof {
        let bits = marks.size() as u32;
        marks.its_words_are_the_one_form();
        assert(proper(bits, marks.packed()) && bytes@ == stored(bits, marks.packed()));
        assert(read is Ok);
        if read is Ok {
            let ghost again = read->Ok_0;
            stored_parts(bits, marks.packed());
            stored_parts(again.size() as u32, again.packed());
            same_words(again.packed(), marks.packed());
            assert(again.size() as u32 == bits);
            assert(crate::filter_frame::laid_out(again.packed()) == crate::filter_frame::laid_out(marks.packed()));
            assert(again.packed() == marks.packed());
            assert(again.size() == marks.size());
        }
    }
    read
}

/// From the sixteen bytes at insertion to the probe after the page is read back.
fn stored_iid_survives_another_insert(entries: usize, first: &[u8; 16], other: &[u8; 16]) {
    let mut marks = PackedBits::new(bits_for(entries) as usize);
    mark_iid(&mut marks, first);
    mark_iid(&mut marks, other);
    match a_stored_filter_reads_back(&marks) {
        Ok(restored) => {
            proof {
                same_filter(marks, restored, spec_u64_from_le_bytes(first@.take(8)),
                    spec_u64_from_le_bytes(first@.skip(8)));
            }
            let present = admits_iid(&restored, first);
            assert(present);
        },
        Err(_) => { assert(false); },
    }
}

/// Bytes that are read are the bytes that a writer makes of the filter that was read.
fn a_filter_has_one_stored_form(input: &[u8]) {
    if let Ok(marks) = read_filter(input) {
        let bytes = write_filter(&marks);
        assert(bytes@ == input@);
    }
}

/// Bytes that are refused are the form of no filter.
fn a_refused_input_stores_no_filter(input: &[u8], marks: &PackedBits)
    requires marks.well(), 1 <= marks.size() <= MAX_BITS,
{
    let bytes = write_filter(marks);
    let result = read_filter(input);
    if let Err(reason) = &result {
        let fault = *reason;
        assert((fault is Count) <==> input@.len() < 4);
        proof {
            marks.its_words_are_the_one_form();
            assert(proper(marks.size() as u32, marks.packed()));
        }
        assert(bytes@ != input@);
    }
}

}
