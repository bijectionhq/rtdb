//! How the rows of a batch are cut into frames, and what a frame says of its length.
//!
//! A frame ends where the selected vectors change their schema, and where the run ends of a copied column could count no
//! further. The length in front of a frame is the one that `frames::frame_length` reads.
//! `verification/verus/batch_fragment` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use {super::frames::be_bytes, vstd::prelude::*};

/// The bytes behind the messages of a frame, which end its stream.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const END: usize = 8;

/// Where the frame that begins at `start` ends, among rows of which some begin a new schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < begins@.len(), 0 < most,
    ensures
        start < out <= begins@.len(), out - start <= most,
        forall|row: int| start < row < out ==> !#[trigger] begins@[row],
        out == begins@.len() || out - start == most || begins@[out as int],
))]
pub(super) fn frame_end(begins: &[bool], start: usize, most: usize) -> usize {
    let mut end = start + 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start < end <= begins@.len(), end - start <= most,
            forall|row: int| start < row < end ==> !#[trigger] begins@[row],
        decreases begins@.len() - end,
    ))]
    while end < begins.len() && end - start < most && !begins[end] { end += 1; }
    end
}

/// The frames of a batch from its first row to its last.
pub(super) struct Frames<'a> {
    begins: &'a [bool],
    most: usize,
    /// The first row that is in no frame yet.
    at: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Frames<'_> {
    pub(super) closed spec fn begins(self) -> Seq<bool> { self.begins@ }
    pub(super) closed spec fn most(self) -> int { self.most as int }
    pub(super) closed spec fn at(self) -> int { self.at as int }
}

/// The rows `start..end` make one frame: no row but the first begins a schema, and the frame ends for a reason.
pub(super) open spec fn is_frame(begins: Seq<bool>, start: int, end: int, most: int) -> bool {
    &&& start < end <= begins.len() && end - start <= most
    &&& forall|row: int| start < row < end ==> !#[trigger] begins[row]
    &&& end == begins.len() || end - start == most || begins[end]
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Frames<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.begins() == begins@, out.most() == most, out.at() == 0,
    ))]
    pub(super) fn of(begins: &'a [bool], most: usize) -> Self { Self { begins, most, at: 0 } }

    /// The rows of the next frame. It begins where the one before it ended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 < old(self).most(), old(self).at() <= old(self).begins().len(),
        ensures
            final(self).begins() == old(self).begins(), final(self).most() == old(self).most(),
            match out {
                Some(rows) => rows.start == old(self).at() && rows.end == final(self).at()
                    && is_frame(old(self).begins(), rows.start as int, rows.end as int, old(self).most()),
                None => old(self).at() == old(self).begins().len() && final(self).at() == old(self).at(),
            },
    ))]
    pub(super) fn next_frame(&mut self) -> Option<Range<usize>> {
        if self.at >= self.begins.len() { return None; }
        let start = self.at;
        self.at = frame_end(self.begins, start, self.most);
        Some(start..self.at)
    }
}

/// The length of a frame with these parts and the end of its stream, and the bytes that it takes with that length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let length = head + metadata + body + END;
        match out { Some((frame, taken)) => frame == length && taken == 8 + length, None => 8 + length > usize::MAX }
    }),
))]
pub(super) fn frame_size(head: usize, metadata: usize, body: usize) -> Option<(usize, usize)> {
    let taken = head as u128 + metadata as u128 + body as u128 + END as u128 + 8;
    if taken > usize::MAX as u128 { return None; }
    Some((taken as usize - 8, taken as usize))
}

/// The length that stands in front of a frame of `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == be_bytes((length as u64 / 0x1_0000_0000u64) as u32) + be_bytes((length as u64 % 0x1_0000_0000u64) as u32),
))]
pub(super) fn length_prefix(length: usize) -> [u8; 8] {
    let high = (length as u64 / 0x1_0000_0000) as u32;
    let low = (length as u64 % 0x1_0000_0000) as u32;
    let out = [
        ((high >> 24u32) & 255) as u8, ((high >> 16u32) & 255) as u8, ((high >> 8u32) & 255) as u8, (high & 255) as u8,
        ((low >> 24u32) & 255) as u8, ((low >> 16u32) & 255) as u8, ((low >> 8u32) & 255) as u8, (low & 255) as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= be_bytes(high) + be_bytes(low)); }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn frames_end_at_a_new_schema_and_at_the_most_rows() {
        let begins = [true, false, false, true, false, false, false, false];
        let cuts = |most| {
            let (mut frames, mut cuts) = (Frames::of(&begins, most), Vec::new());
            while let Some(rows) = frames.next_frame() { cuts.push(rows.end); }
            cuts
        };
        assert_eq!((cuts(usize::MAX), cuts(2), cuts(1)), (vec![3, 8], vec![2, 3, 5, 7, 8], (1..=8).collect()));
    }

    #[test]
    fn a_length_is_written_as_it_is_read() {
        for length in [0, 1, 255, 0x1234_5678] {
            assert_eq!(length_prefix(length), (length as u64).to_be_bytes());
            let frame = [&length_prefix(3)[..], &[1, 2, 3, 4]].concat();
            assert_eq!(super::super::frames::frame_length(&frame), Some(3));
        }
        assert_eq!((frame_size(1, 2, 3), frame_size(usize::MAX - 16, 0, 0)), (Some((14, 22)), Some((usize::MAX - 8, usize::MAX))));
        assert_eq!(frame_size(usize::MAX - 15, 0, 0), None);
    }
}
