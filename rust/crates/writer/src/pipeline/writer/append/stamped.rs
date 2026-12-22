//! The position that a sealed frame carries.
//!
//! `verification/verus/segment_boundary` mounts this file. Bijection's `AppendedFrames.Stamps` and `Fits` ask this of every
//! append: the frame carries the position it is written at, and that position is a `u64`.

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
