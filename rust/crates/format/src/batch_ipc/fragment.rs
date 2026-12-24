//! How the rows of a batch are cut into frames, and what a frame says of its length.
//!
//! A frame ends where the selected vectors change their schema, and where the run ends of a copied column could count no
//! further. The length in front of a frame is the one that `frames::frame_length` reads.
//! `verification/verus/batch_fragment` mounts this file.

#![allow(unexpected_cfgs)]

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
    out@ == be_bytes((length / 0x1_0000_0000) as u32) + be_bytes((length % 0x1_0000_0000) as u32),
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
            let (mut start, mut cuts) = (0, Vec::new());
            while start < begins.len() { start = frame_end(&begins, start, most); cuts.push(start); }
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
