//! How long an Arrow message is on the wire, and where each buffer of a body lies.
//!
//! A message is its prefix, its metadata, zeros up to an alignment, and its body. A buffer is followed by zeros up to an
//! alignment. A length that its field cannot state is refused. `verification/verus/message_frame` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_multiples_basic, lemma_mod_pos_bound}, prelude::*, std_specs::num::next_multiple_of};

/// The prefix and the metadata of one message, with the zeros that end them on an alignment.
#[derive(Clone, Copy)]
pub struct MessageFrame {
    prefix: usize,
    length: i32,
    padding: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A prefix with a continuation marker takes eight bytes, and one without it four.
pub open spec fn prefix_of(continuation: bool) -> int { if continuation { 8 } else { 4 } }

impl MessageFrame {
    /// The bytes of the prefix, those that the prefix states for the metadata, and the zeros among them.
    pub closed spec fn parts(self) -> (int, int, int) { (self.prefix as int, self.length as int, self.padding as int) }

    pub open spec fn well(self) -> bool {
        0 <= self.parts().0 <= 8 && 0 <= self.parts().2 <= self.parts().1 <= i32::MAX
    }
}

/// The least multiple is one, is not less, and is less than one alignment away.
pub proof fn least_multiple(length: int, alignment: int)
    requires 0 <= length, 0 < alignment,
    ensures
        next_multiple_of(length, alignment) % alignment == 0,
        length <= next_multiple_of(length, alignment) < length + alignment,
{
    lemma_mod_pos_bound(length, alignment);
    lemma_fundamental_div_mod(length, alignment);
    let next = length / alignment + 1;
    lemma_mod_multiples_basic(next, alignment);
    assert(next * alignment == length - length % alignment + alignment) by (nonlinear_arith)
        requires length == alignment * (length / alignment) + length % alignment, next == length / alignment + 1;
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl MessageFrame {
    /// The frame of `metadata` bytes whose prefix and metadata end on `alignment`, or `None` where the prefix cannot state it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires alignment > 0,
        ensures ({
            let prefix = prefix_of(continuation);
            let framed = next_multiple_of(prefix + metadata, alignment as int);
            match out {
                Some(frame) => frame.well() && frame.parts() == (prefix, framed - prefix, framed - prefix - metadata),
                None => framed > usize::MAX || framed - prefix > i32::MAX,
            }
        }),
    ))]
    pub fn of(metadata: usize, continuation: bool, alignment: usize) -> Option<MessageFrame> {
        #[cfg(verus_keep_ghost)]
        proof! { least_multiple(prefix_of(continuation) + metadata, alignment as int); }
        let prefix: usize = if continuation { 8 } else { 4 };
        let unpadded = match prefix.checked_add(metadata) { Some(bytes) => bytes, None => return None };
        let framed = match unpadded.checked_next_multiple_of(alignment) { Some(bytes) => bytes, None => return None };
        let length = framed - prefix;
        if length > i32::MAX as usize { return None; }
        Some(MessageFrame { prefix, length: length as i32, padding: framed - unpadded })
    }

    /// What the prefix states for the metadata, zeros included.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.parts().1))]
    pub fn metadata_length(self) -> i32 { self.length }

    /// The zeros behind the metadata.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.parts().2))]
    pub fn padding(self) -> usize { self.padding }

    /// The bytes of the message with a body of `body` bytes, or `None` where no address holds them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures match out {
            Some(bytes) => bytes == self.parts().0 + self.parts().1 + body,
            None => self.parts().0 + self.parts().1 + body > usize::MAX,
        },
    ))]
    pub fn whole(self, body: usize) -> Option<usize> { (self.prefix + self.length as usize).checked_add(body) }
}

/// What a body states for a buffer of `length` bytes at `at`, and where the next buffer lies. `None` where a field cannot
/// state one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at >= 0, alignment > 0,
    ensures ({
        let taken = next_multiple_of(length as int, alignment as int);
        match out {
            Some((stated, next)) => stated == length && next == at + taken,
            None => taken > usize::MAX || at + taken > i64::MAX,
        }
    }),
))]
pub fn placed_buffer(at: i64, length: usize, alignment: usize) -> Option<(i64, i64)> {
    #[cfg(verus_keep_ghost)]
    proof! { least_multiple(length as int, alignment as int); }
    let taken = match length.checked_next_multiple_of(alignment) { Some(bytes) => bytes, None => return None };
    if taken as u64 > i64::MAX as u64 { return None; }
    match at.checked_add(taken as i64) {
        Some(next) => Some((length as i64, next)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{MessageFrame, placed_buffer};

    #[test]
    fn a_frame_ends_on_its_alignment_and_its_length_fits_its_field() {
        let frame = MessageFrame::of(17, true, 8).unwrap();
        assert_eq!((frame.metadata_length(), frame.padding(), frame.whole(64)), (24, 7, Some(96)));
        assert_eq!(frame.whole(usize::MAX - 31), None);
        let legacy = MessageFrame::of(17, false, 8).unwrap();
        assert_eq!((legacy.metadata_length(), legacy.padding()), (20, 3));
        let last = i32::MAX as usize - 7;
        assert_eq!(MessageFrame::of(last, true, 8).unwrap().metadata_length() as usize, last);
        assert!(MessageFrame::of(last + 1, true, 8).is_none() && MessageFrame::of(usize::MAX, true, 8).is_none());
    }

    #[test]
    fn a_buffer_lies_behind_the_one_before_it() {
        assert_eq!(placed_buffer(64, 65, 64), Some((65, 192)));
        assert_eq!(placed_buffer(64, 0, 64), Some((0, 64)));
        assert_eq!(placed_buffer(i64::MAX - 7, 1, 8), None);
        assert_eq!(placed_buffer(0, usize::MAX, 8), None);
    }
}
