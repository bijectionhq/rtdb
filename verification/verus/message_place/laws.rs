// The writer and the readers of a message agree on where each part lies.

use crate::buffer_layout::placed;
use crate::field::number32;
use crate::message_frame::{least_multiple, placed_buffer, prefix_of, MessageFrame};
use crate::message_place::{
    a_prefix_has_one_form, a_written_message_is_read, body_place, message_bytes, metadata_place, prefix_bytes,
    prefix_extent, prefix_in, put_message, zeros_of, MessagePrefix,
};
use vstd::prelude::*;

verus! {

/// A message that was written behind other bytes is read back: its metadata with the zeros, then exactly its body. The
/// next message is looked for where this one ends.
fn a_message_is_read_as_it_was_written(before: Vec<u8>, metadata: &[u8], body: &[u8])
    requires metadata@.len() <= 1000, body@.len() <= 1000, before@.len() <= 1000,
{
    proof { least_multiple(8 + metadata@.len() as int, 8); }
    let mut bytes = before;
    let position = bytes.len();
    if let Some(frame) = MessageFrame::of(metadata.len(), true, 8) {
        let ghost padding = frame.parts().2;
        put_message(&mut bytes, frame, metadata, body);
        proof {
            let message = message_bytes(true, metadata@, padding, body@);
            assert(bytes@.skip(position as int) =~= message + Seq::<u8>::empty());
            a_written_message_is_read(true, metadata@, padding, body@, Seq::empty());
        }
        let found = metadata_place(bytes.as_slice(), position);
        assert(found is Ok);
        if let Ok(place) = found {
            assert(bytes@.subrange(place.start as int, place.end as int) == metadata@ + zeros_of(padding));
            assert(bytes@.skip(place.end as int) =~= body@);
            let behind = body_place(place.end, body.len() as i64, bytes.len());
            assert(behind matches Ok(held) && held.start == place.end && held.end == bytes@.len());
        }
    }
}

/// What a prefix is read from is what the writer gives for it, so no two prefixes state the same.
proof fn two_prefixes_that_state_the_same_are_the_same(one: Seq<u8>, other: Seq<u8>)
    requires
        prefix_in(one) is Some, prefix_in(other) is Some,
        prefix_in(one).unwrap().0 == prefix_in(other).unwrap().0,
        prefix_in(one).unwrap().1 == prefix_in(other).unwrap().1,
        prefix_in(one).unwrap().2 == prefix_in(other).unwrap().2,
    ensures one == other,
{
    a_prefix_has_one_form(one);
    a_prefix_has_one_form(other);
}

/// The bytes that a reader fetches by the first four are a whole prefix.
fn a_fetched_prefix_is_whole(first: [u8; 4], more: [u8; 4]) {
    let extent = prefix_extent(first);
    proof { assert(first@.take(4) =~= first@); }
    if extent == 4 {
        let mut input = first.as_slice();
        let prefix = MessagePrefix::take(&mut input);
        assert(prefix is Some);
    } else {
        let held = [first[0], first[1], first[2], first[3], more[0], more[1], more[2], more[3]];
        proof { assert(held@.take(4) =~= first@); }
        let mut input = held.as_slice();
        let prefix = MessagePrefix::take(&mut input);
        assert(prefix is Some);
    }
}

/// A buffer that the writer places is found by the reader at the same bytes, and ends before the next one.
fn a_placed_buffer_is_found(at: i64, length: usize, alignment: usize, body: usize)
    requires at >= 0, alignment > 0,
{
    proof { least_multiple(length as int, alignment as int); }
    if let Some((stated, next)) = placed_buffer(at, length, alignment) {
        if next as u64 <= body as u64 {
            let found = placed(at, stated, body);
            assert(found matches Ok(place) && place.start == at && place.end == at + length && place.end <= next);
        }
    }
}

}
