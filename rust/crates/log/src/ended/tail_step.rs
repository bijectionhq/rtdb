//! The walk that opens every batch of a dropped log's last segment before the drop is certified.
//!
//! `verification/verus/held_tail` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a verified batch over `(previous_last, last]` is the next one of a walk that has opened everything through
/// `through` and goes to `end`. `linked` says that it is of this segment and continues the walk's chain, and `reseals` that
/// it holds the batch the drop selected as its last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> previous_last == through && linked && through < last <= end && (last == end ==> reseals),
))]
pub(super) fn extends(through: u64, end: u64, previous_last: u64, last: u64, linked: bool, reseals: bool) -> bool {
    previous_last == through && linked && through < last && last <= end && (last < end || reseals)
}

/// Reject a different database, end witness or pool before reading the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_db && dropped && end == last && same_pool),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.tailBasis
pub(super) fn basis(same_db: bool, dropped: bool, end: u64, last: u64, same_pool: bool) -> bool {
    same_db && dropped && same_pool && end == last
}

/// The first unopened position exists exactly while the terminal cut is ahead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (through < end),
        out matches Some(at) ==> at == through + 1 && at <= end,
))]
pub(super) fn next_position(through: u64, end: u64) -> Option<u64> {
    if through < end { Some(through + 1) } else { None }
}

/// A batch opens every position after the previous cut, with no trailing frames.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous < last && previous + count == last),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.fullSpan
pub(super) fn full_span(previous: u64, last: u64, count: usize) -> bool {
    previous < last && last - previous == count as u64
}

/// The batch must extend the authenticated chain and supply exactly the frames it signs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> previous == through && link.0 && link.1 && through < last <= end &&
        (last == end ==> reseals) && through + count == last,
))]
pub(super) fn batch_step(
    through: u64, end: u64, previous: u64, last: u64, link: (bool, bool), reseals: bool, count: usize,
) -> bool {
    extends(through, end, previous, last, link.0 && link.1, reseals) && full_span(through, last, count)
}

/// Slot zero follows the previous cut. Testing the difference first excludes both additions wrapping.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> previous + offset < last,
        out matches Some(point) ==> previous < point <= last && point == previous + 1 + offset,
))]
pub(super) fn frame_at(previous: u64, last: u64, offset: usize) -> Option<u64> {
    if previous >= last || offset as u64 >= last - previous { return None; }
    Some(previous + 1 + offset as u64)
}

/// Stopping without another position does not by itself certify the tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through == end && selected_chain),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.tailComplete
pub(super) fn complete(through: u64, end: u64, selected_chain: bool) -> bool {
    selected_chain && through == end
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_batch_has_no_slot_after_the_last_word() {
        let previous = u64::MAX - 2;
        assert!(full_span(previous, u64::MAX, 2));
        assert!(!full_span(previous, u64::MAX, 1));
        assert!(!full_span(previous, u64::MAX, 3));
        assert!(!full_span(previous, previous, 0));
        assert_eq!(frame_at(previous, u64::MAX, 0), Some(u64::MAX - 1));
        assert_eq!(frame_at(previous, u64::MAX, 1), Some(u64::MAX));
        assert_eq!(frame_at(previous, u64::MAX, 2), None);
        assert_eq!(frame_at(u64::MAX, previous, 0), None);
    }
}
