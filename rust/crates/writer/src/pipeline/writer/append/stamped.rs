//! The position that a sealed frame carries.
//!
//! `verification/verus/segment_boundary` mounts this file. Every append owes this: the frame carries the
//! position it is written at, and that position is a `u64`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the frame at `offset` in a group that is appended at `first` carries the position it will be written at. The sum
/// does not wrap: a group that would pass the last position carries no such frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (first + offset == at)))]
pub(super) fn carries(first: u64, offset: u64, at: u64) -> bool {
    match first.checked_add(offset) {
        Some(position) => position == at,
        None => false,
    }
}

/// The position after a group of `count` frames that is appended at `first`. The writer keeps it for its next append, so a
/// group that leaves none is refused, and every frame lies strictly below the last position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first + count <= u64::MAX { Some((first + count) as u64) } else { None },
))]
pub(super) fn after(first: u64, count: u64) -> Option<u64> {
    first.checked_add(count)
}

#[cfg(test)]
#[test]
fn a_group_leaves_a_position_after_it() {
    assert_eq!(after(7, 3), Some(10));
    assert_eq!(after(u64::MAX - 1, 1), Some(u64::MAX));
    assert_eq!(after(u64::MAX, 1), None);
    assert_eq!(after(u64::MAX - 1, 2), None);
}
