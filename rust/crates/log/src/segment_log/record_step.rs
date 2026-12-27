//! Record size, delivery and append boundaries.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if beside <= limit { limit - beside } else { 0 }))]
pub(super) fn remaining_bytes(limit: usize, beside: usize) -> usize {
    if beside < limit { limit - beside } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes > room))]
pub(super) fn over_limit(bytes: usize, room: usize) -> bool {
    bytes > room
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes >= append / 2))]
pub(super) fn try_compression(bytes: usize, append: usize) -> bool {
    bytes >= append / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> taken == offered,
    out matches Some(delivered) ==> delivered == tail,
))]
pub(super) fn complete_tail<T>(taken: usize, offered: usize, tail: T) -> Option<T> {
    if taken == offered { Some(tail) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> remaining is None || remaining == Some(0usize)))]
pub(super) fn needs_page(remaining: Option<usize>) -> bool {
    match remaining { None => true, Some(n) => n == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> refused || deferred != 0))]
pub(super) fn stop_sending(refused: bool, deferred: usize) -> bool {
    refused || deferred != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sent == 1 && !deferred && !refused))]
pub(super) fn single_reply(sent: usize, deferred: bool, refused: bool) -> bool {
    sent == 1 && !deferred && !refused
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> idle && witnessed != 0))]
pub(super) fn mixed_witnesses(idle: bool, witnessed: usize) -> bool {
    idle && witnessed != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> committed > applied || timed_out))]
pub(super) fn poll_complete(committed: u64, applied: u64, timed_out: bool) -> bool {
    committed > applied || timed_out
}

/// An unfiltered birth cannot acquire a filter during sealing, or vice versa.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated == derived))]
pub(super) fn filter_matches(stated: Option<[u8; 32]>, derived: Option<[u8; 32]>) -> bool {
    match (stated, derived) {
        (None, None) => true,
        (Some(left), Some(right)) => left == right,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// A punctured predecessor advances exactly to the successor base, without wrapping.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> end < u64::MAX,
    out matches Some(base) ==> base == end + 1,
))]
pub(super) fn puncture_floor(end: u64) -> Option<u64> {
    end.checked_add(1)
}

#[cfg(test)]
mod tests {
    use super::{filter_matches, puncture_floor};

    #[test]
    fn puncture_advances_only_to_a_representable_successor() {
        assert_eq!(puncture_floor(0), Some(1));
        assert_eq!(puncture_floor(u64::MAX - 1), Some(u64::MAX));
        assert_eq!(puncture_floor(u64::MAX), None);
    }

    #[test]
    fn sealing_preserves_filter_presence_and_contents() {
        let digest = Some([5; 32]);
        assert!(filter_matches(None, None));
        assert!(filter_matches(digest, digest));
        assert!(!filter_matches(digest, Some([6; 32])));
        assert!(!filter_matches(digest, None));
        assert!(!filter_matches(None, digest));
    }
}
