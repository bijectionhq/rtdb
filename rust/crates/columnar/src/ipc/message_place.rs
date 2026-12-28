//! The prefix of an Arrow message, and where the metadata and the body behind it lie.
//!
//! The prefix states the length of the metadata in four little-endian bytes. Since V5 four bytes of ones stand in front
//! of them. The writer and every reader take the prefix from here. A length that is read is not trusted: it names a
//! place only where it is no negative number and its end lies inside the bytes that are held.
//! `verification/verus/message_place` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_storage_encoding::field::{self, Misfit};

use super::message_frame::MessageFrame;
#[cfg(verus_keep_ghost)]
use {
    super::message_frame::{least_multiple, prefix_of},
    rtdb_storage_encoding::field::{a_part_is_taken, a_take_splits, bytes32, number32, numbers_have_one_form, taken},
    vstd::{prelude::*, std_specs::num::next_multiple_of},
};

/// The bytes in front of the metadata of one message.
pub struct MessagePrefix {
    bytes: [u8; 8],
    continuation: bool,
    pub metadata_length: i32,
}

/// Why no message lies at a place.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MessageFault {
    /// The bytes end inside the prefix.
    Prefix,
    /// A length is negative.
    Negative,
    /// The end of a part is no `usize`.
    Overflow,
    /// A part passes the end of the bytes.
    Outside,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A signed length as the word that states it.
pub open spec fn word_of(length: int) -> u32 {
    if length >= 0 { length as u32 } else { (length + 0x1_0000_0000) as u32 }
}

/// The signed length that a word states.
pub open spec fn signed_of(word: u32) -> int { if word < 0x8000_0000 { word as int } else { word - 0x1_0000_0000 } }

pub open spec fn prefix_bytes(continuation: bool, length: int) -> Seq<u8> {
    if continuation { bytes32(u32::MAX) + bytes32(word_of(length)) } else { bytes32(word_of(length)) }
}

/// Whether the marker stands in front, the stated length, and the bytes behind the prefix.
pub open spec fn prefix_in(input: Seq<u8>) -> Option<(bool, int, Seq<u8>)> {
    match taken(input, 4) {
        Some((word, rest)) => if number32(word) == u32::MAX {
            match taken(rest, 4) {
                Some((length, rest)) => Some((true, signed_of(number32(length)), rest)),
                None => None,
            }
        } else {
            Some((false, signed_of(number32(word)), rest))
        },
        None => None,
    }
}

/// The metadata of the message at the front, its zeros included, and the bytes behind it.
pub open spec fn metadata_in(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match prefix_in(input) {
        Some((_, length, rest)) => taken(rest, length),
        None => None,
    }
}

pub open spec fn zeros_of(count: int) -> Seq<u8> { Seq::new(count as nat, |i: int| 0u8) }

/// One whole message, with `padding` zeros between its metadata and its body.
pub open spec fn message_bytes(continuation: bool, metadata: Seq<u8>, padding: int, body: Seq<u8>) -> Seq<u8> {
    prefix_bytes(continuation, metadata.len() + padding) + metadata + zeros_of(padding) + body
}

/// The bytes behind a prefix are the input without its first four or eight bytes.
pub proof fn a_prefix_is_a_front(input: Seq<u8>)
    ensures prefix_in(input) matches Some((continuation, _, rest)) ==>
        prefix_of(continuation) <= input.len() && rest == input.skip(prefix_of(continuation)),
{
    if input.len() >= 8 { assert(input.skip(4).skip(4) =~= input.skip(8)); }
}

impl MessagePrefix {
    /// Whether the marker stands in front, and the stated length.
    pub closed spec fn parts(self) -> (bool, int) { (self.continuation, self.metadata_length as int) }

    pub closed spec fn well(self) -> bool {
        self.bytes@.take(prefix_of(self.continuation)) == prefix_bytes(self.continuation, self.metadata_length as int)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == word_of(length as int)))]
fn word(length: i32) -> u32 {
    if length >= 0 { length as u32 } else { (length - i32::MIN) as u32 + 0x8000_0000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == signed_of(word)))]
fn signed(word: u32) -> i32 {
    if word < 0x8000_0000 { word as i32 } else { (word - 0x8000_0000) as i32 + i32::MIN }
}

/// How many bytes the prefix takes that begins with these four.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == prefix_of(number32(first@) == u32::MAX)))]
pub fn prefix_extent(first: [u8; 4]) -> usize {
    let word = (first[0] as u32) | ((first[1] as u32) << 8u32) | ((first[2] as u32) << 16u32) | ((first[3] as u32) << 24u32);
    if word == u32::MAX { 8 } else { 4 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl MessagePrefix {
    /// The length on the wire counts the padding but excludes the prefix itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires alignment > 0,
        ensures ({
            let width = prefix_of(continuation);
            let end = next_multiple_of(width + metadata, alignment as int);
            match out {
                Some((prefix, pad)) => prefix.well()
                    && prefix.parts() == (continuation, metadata + pad)
                    && width + metadata + pad == end
                    && pad < alignment,
                None => end > usize::MAX || end - width > i32::MAX,
            }
        }),
    ))]
    pub(super) fn aligned_prefix(metadata: usize, continuation: bool, alignment: usize) -> Option<(Self, usize)> {
        #[cfg(verus_keep_ghost)]
        proof! { least_multiple(prefix_of(continuation) + metadata, alignment as int); }
        match MessageFrame::of(metadata, continuation, alignment) {
            Some(frame) => Some((Self::new(continuation, frame.metadata_length()), frame.padding())),
            None => None,
        }
    }

    /// The prefix of metadata whose length already counts its zeros.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.well(), out.parts() == (continuation, metadata_length as int),
    ))]
    pub fn new(continuation: bool, metadata_length: i32) -> Self {
        let n = word(metadata_length);
        let (a, b, c, d) = ((n & 255) as u8, ((n >> 8u32) & 255) as u8, ((n >> 16u32) & 255) as u8, ((n >> 24u32) & 255) as u8);
        let bytes = if continuation { [255u8, 255, 255, 255, a, b, c, d] } else { [a, b, c, d, 0, 0, 0, 0] };
        #[cfg(verus_keep_ghost)]
        proof! {
            let ones = 0xffff_ffffu32;
            assert(ones & 255 == 255 && (ones >> 8u32) & 255 == 255 && (ones >> 16u32) & 255 == 255
                && (ones >> 24u32) & 255 == 255) by (bit_vector) requires ones == 0xffff_ffffu32;
            assert(bytes@.take(prefix_of(continuation)) =~= prefix_bytes(continuation, metadata_length as int));
        }
        Self { bytes, continuation, metadata_length }
    }

    /// The prefix at the front of the input. An input that ends inside it stays as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(prefix) ==> prefix.well()
            && prefix_in((*old(input))@) == Some((prefix.parts().0, prefix.parts().1, (*final(input))@)),
        out is None ==> prefix_in((*old(input))@) is None && *final(input) == *old(input),
    ))]
    pub fn take<'a>(input: &mut &'a [u8]) -> Option<Self> {
        let mut ahead: &'a [u8] = *input;
        let first = match field::u32_le(&mut ahead) { Some(first) => first, None => return None };
        let continuation = first == u32::MAX;
        let stated = if continuation {
            match field::u32_le(&mut ahead) { Some(stated) => stated, None => return None }
        } else {
            first
        };
        *input = ahead;
        Some(Self::new(continuation, signed(stated)))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out@ == prefix_bytes(self.parts().0, self.parts().1),
    ))]
    pub fn bytes(&self) -> &[u8] {
        let (prefix, _) = self.bytes.as_slice().split_at(if self.continuation { 8 } else { 4 });
        #[cfg(verus_keep_ghost)]
        proof! { assert(prefix@ =~= self.bytes@.take(prefix_of(self.continuation))); }
        prefix
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.parts().0))]
    pub fn has_continuation(&self) -> bool { self.continuation }
}

/// Where the metadata of the message at `position` lies by its prefix. Its end may pass the end of the bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(place) ==> position <= place.start <= bytes@.len()
        && (prefix_in(bytes@.skip(position as int)) matches Some((_, length, rest))
            && 0 <= length && place.end == place.start + length && rest == bytes@.skip(place.start as int)),
    out matches Err(why) ==> match why {
        MessageFault::Prefix => position > bytes@.len() || prefix_in(bytes@.skip(position as int)) is None,
        MessageFault::Negative => prefix_in(bytes@.skip(position as int)) matches Some((_, length, _)) && length < 0,
        MessageFault::Overflow => prefix_in(bytes@.skip(position as int)) matches Some((_, length, rest))
            && bytes@.len() - rest.len() + length > usize::MAX,
        MessageFault::Outside => false,
    },
))]
pub fn stated_metadata(bytes: &[u8], position: usize) -> Result<Range<usize>, MessageFault> {
    if position > bytes.len() { return Err(MessageFault::Prefix); }
    let (_, ahead) = bytes.split_at(position);
    #[cfg(verus_keep_ghost)]
    proof! { assert(ahead@ =~= bytes@.skip(position as int)); }
    let mut input = ahead;
    let prefix = match MessagePrefix::take(&mut input) { Some(prefix) => prefix, None => return Err(MessageFault::Prefix) };
    #[cfg(verus_keep_ghost)]
    proof! {
        a_prefix_is_a_front(ahead@);
        let behind = position + prefix_of(prefix.parts().0);
        assert(input@ =~= bytes@.skip(behind));
    }
    if prefix.metadata_length < 0 { return Err(MessageFault::Negative); }
    let start = bytes.len() - input.len();
    match start.checked_add(prefix.metadata_length as usize) {
        Some(end) => Ok(start..end),
        None => Err(MessageFault::Overflow),
    }
}

/// Where the metadata of the message at `position` lies, all of it inside the bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> position <= bytes@.len() && metadata_in(bytes@.skip(position as int)) is Some,
    out matches Ok(place) ==> position <= place.start <= place.end <= bytes@.len()
        && metadata_in(bytes@.skip(position as int))
            == Some((bytes@.subrange(place.start as int, place.end as int), bytes@.skip(place.end as int))),
))]
pub fn metadata_place(bytes: &[u8], position: usize) -> Result<Range<usize>, MessageFault> {
    let total = bytes.len();
    let place = match stated_metadata(bytes, position) {
        Ok(place) => place,
        Err(why) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                if position <= total {
                    assert(bytes@.len() <= usize::MAX);
                    if let Some((_, length, rest)) = prefix_in(bytes@.skip(position as int)) {
                        assert(taken(rest, length) is None);
                    }
                }
            }
            return Err(why);
        }
    };
    if place.end > bytes.len() { return Err(MessageFault::Outside); }
    #[cfg(verus_keep_ghost)]
    proof! {
        let rest = bytes@.skip(place.start as int);
        let length = place.end - place.start;
        assert(rest.take(length) =~= bytes@.subrange(place.start as int, place.end as int));
        assert(rest.skip(length) =~= bytes@.skip(place.end as int));
    }
    Ok(place)
}

/// Where a body of `stated` bytes lies behind the metadata, all of it inside the `held` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> 0 <= stated && metadata_end + stated <= held,
    out matches Ok(place) ==> place.start == metadata_end && place.end == metadata_end + stated,
))]
pub fn body_place(metadata_end: usize, stated: i64, held: usize) -> Result<Range<usize>, MessageFault> {
    if stated < 0 { return Err(MessageFault::Negative); }
    let length = match usize::try_from(stated) { Ok(length) => length, Err(_) => return Err(MessageFault::Overflow) };
    match field::span(metadata_end, length, held) {
        Ok(place) => Ok(place),
        Err(Misfit::Overflow) => Err(MessageFault::Overflow),
        Err(Misfit::Outside) => Err(MessageFault::Outside),
    }
}

/// How many bytes to make room for next, where a stream states a part of `stated` bytes and `held` of them have arrived.
/// The room at most doubles what arrived, or is `first` bytes, so a stream that states more than it has gets no more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held < stated, first > 0,
    ensures 0 < out, held + out <= stated, out <= held || out <= first,
))]
pub fn next_room(held: usize, stated: usize, first: usize) -> usize {
    let room = if held < first { first } else { held };
    if room < stated - held { room } else { stated - held }
}

/// Whether `packed` bytes of Zstandard can decode to `stated` bytes. A block decodes to at most 128 KiB, and one with any
/// content takes at least four bytes: three of its header and the one that it repeats (RFC 8878). So a stream that states
/// more is refused before memory is taken for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stated <= packed as int / 4 * 131072)))]
pub fn may_decode_to(packed: usize, stated: usize) -> bool {
    match (packed / 4).checked_mul(131072) { Some(most) => stated <= most, None => true }
}

/// Where the body begins in a block of `held` bytes, once the footer's two lengths are all of the block.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= metadata && 0 <= body && metadata + body == held,
    out matches Some(cut) ==> cut == metadata,
))]
pub fn block_cut(metadata: i32, body: i64, held: usize) -> Option<usize> {
    if metadata < 0 || body < 0 { return None; }
    let cut = metadata as usize;
    if cut <= held && (held - cut) as u64 == body as u64 { Some(cut) } else { None }
}

/// The metadata length that the prefix of a block states whose prefix, metadata and zeros take `block` bytes. `None`
/// where `metadata` bytes do not fit into it, or the body behind it would begin at no multiple of eight.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> metadata + 8 <= block && block % 8 == 0,
    out matches Some(length) ==> length == block - 8,
))]
pub fn refilled_metadata(metadata: usize, block: i32) -> Option<i32> {
    if block < 8 || block as usize % 8 != 0 { return None; }
    let length = block - 8;
    if metadata <= length as usize { Some(length) } else { None }
}

/// How many bytes in front of a part make it begin at a multiple of `alignment`, when it began at `start` without them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires alignment > 0,
    ensures out < alignment, (start + out) % (alignment as int) == 0,
))]
pub fn lead(start: usize, alignment: usize) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! { least_multiple(start as int, alignment as int); }
    let past = start % alignment;
    let gap = if past == 0 { 0 } else { alignment - past };
    #[cfg(verus_keep_ghost)]
    proof! { assert(start + gap == next_multiple_of(start as int, alignment as int)); }
    gap
}

/// Writes one message with a continuation marker behind what `out` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires frame.well(), frame.parts().0 == 8, frame.parts().1 == metadata@.len() + frame.parts().2,
    ensures final(out)@ == old(out)@ + message_bytes(true, metadata@, frame.parts().2, body@),
))]
pub fn put_message(out: &mut Vec<u8>, frame: MessageFrame, metadata: &[u8], body: &[u8]) {
    let prefix = MessagePrefix::new(true, frame.metadata_length());
    field::put(out, prefix.bytes());
    field::put(out, metadata);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost written = out@; }
    let padding = frame.padding();
    let mut done = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(written + zeros_of(0) =~= written); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant done <= padding, out@ == written + zeros_of(done as int),
        decreases padding - done,
    ))]
    while done < padding {
        out.push(0);
        done += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= written + zeros_of(done as int)); }
    }
    field::put(out, body);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + message_bytes(true, metadata@, frame.parts().2, body@)); }
}

#[cfg(verus_keep_ghost)]
verus! {

/// What was written is read: the metadata with its zeros, and behind it the body.
pub proof fn a_written_message_is_read(continuation: bool, metadata: Seq<u8>, padding: int, body: Seq<u8>, rest: Seq<u8>)
    requires 0 <= padding, metadata.len() + padding <= i32::MAX,
    ensures metadata_in(message_bytes(continuation, metadata, padding, body) + rest)
        == Some((metadata + zeros_of(padding), body + rest)),
{
    numbers_have_one_form();
    let held = metadata + zeros_of(padding);
    let word = word_of(metadata.len() + padding);
    let input = message_bytes(continuation, metadata, padding, body) + rest;
    let behind = held + (body + rest);
    if continuation {
        assert(input =~= bytes32(u32::MAX) + (bytes32(word) + behind));
        a_part_is_taken(bytes32(u32::MAX), bytes32(word) + behind);
    } else {
        assert(input =~= bytes32(word) + behind);
    }
    a_part_is_taken(bytes32(word), behind);
    a_part_is_taken(held, body + rest);
}

/// A prefix that is read has exactly the bytes that the writer gives it.
pub proof fn a_prefix_has_one_form(input: Seq<u8>)
    ensures prefix_in(input) matches Some((continuation, length, rest)) ==>
        input == prefix_bytes(continuation, length) + rest,
{
    numbers_have_one_form();
    a_take_splits(input, 4);
    if let Some((first, behind)) = taken(input, 4) {
        a_take_splits(behind, 4);
        assert(bytes32(number32(first)) == first);
        assert(word_of(signed_of(number32(first))) == number32(first));
        if number32(first) == u32::MAX {
            if let Some((length, rest)) = taken(behind, 4) {
                assert(bytes32(number32(length)) == length);
                assert(word_of(signed_of(number32(length))) == number32(length));
                assert(input =~= (first + length) + rest);
            }
        }
    }
}

}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_message_is_found_where_its_prefix_says() {
        let mut bytes = vec![9; 3];
        put_message(&mut bytes, MessageFrame::of(5, true, 8).unwrap(), &[7; 5], &[1, 2]);
        assert_eq!(bytes[3..], [255, 255, 255, 255, 8, 0, 0, 0, 7, 7, 7, 7, 7, 0, 0, 0, 1, 2]);
        assert_eq!(metadata_place(&bytes, 3), Ok(11..19));
        assert_eq!(metadata_place(&bytes[..18], 3), Err(MessageFault::Outside));
        assert_eq!((metadata_place(&bytes[..10], 3), metadata_place(&bytes, 22)), (Err(MessageFault::Prefix), Err(MessageFault::Prefix)));
        assert_eq!(metadata_place(&[2, 0, 0, 0, 6, 6], 0), Ok(4..6));
        assert_eq!(metadata_place(&[0xfe, 255, 255, 255, 0, 0], 0), Err(MessageFault::Negative));
        for length in [0, 1, -1, i32::MIN, i32::MAX] {
            let prefix = MessagePrefix::new(true, length);
            assert_eq!(prefix.bytes()[4..], length.to_le_bytes());
            assert_eq!(MessagePrefix::take(&mut prefix.bytes()).unwrap().metadata_length, length);
        }
    }

    #[test]
    fn a_body_and_a_block_lie_inside_their_bytes() {
        assert_eq!((body_place(8, 4, 12), body_place(8, 0, 8)), (Ok(8..12), Ok(8..8)));
        assert_eq!((body_place(8, 5, 12), body_place(8, -1, 12)), (Err(MessageFault::Outside), Err(MessageFault::Negative)));
        assert_eq!((block_cut(8, 4, 12), block_cut(8, 5, 12), block_cut(-8, 20, 12)), (Some(8), None, None));
        assert_eq!((refilled_metadata(8, 16), refilled_metadata(9, 16), refilled_metadata(1, 12)), (Some(8), None, None));
        assert_eq!((next_room(0, 9, 4), next_room(4, 9, 4), next_room(8, 9, 4), next_room(6, 90, 4)), (4, 4, 1, 6));
        assert_eq!((lead(0, 64), lead(1, 64), lead(64, 64), lead(120, 64)), (0, 63, 0, 8));
    }
}
