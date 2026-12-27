//! Which position a decided body takes, whether a framed body carries the chain on, and what is left of the extent behind it.
//!
//! `verification/verus/w36_c02_steps` mounts this file and `rust/crates/derivation` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a framed body stands to the one before it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Link {
    Follows,
    /// The frame counts another position than the next one.
    Skips,
    /// The frame commits to another body, or to another history before it.
    Diverges,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn followed(prior: u64) -> Option<u64> {
    if prior < u64::MAX { Some((prior + 1) as u64) } else { None }
}

/// The count of a frame is judged before its commitment, so a gap is never told as a divergence.
pub(super) open spec fn linked(counted: u64, next: u64, committed: u64, same_digest: bool) -> Link {
    if counted != next {
        Link::Skips
    } else if committed == next && same_digest {
        Link::Follows
    } else {
        Link::Diverges
    }
}

pub(super) open spec fn behind(left: u64, frame: u64) -> Option<u64> {
    if frame <= left { Some((left - frame) as u64) } else { None }
}

}

/// The position of the body behind `prior`. None where the positions are used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == followed(prior)))]
pub(super) fn next_position(prior: u64) -> Option<u64> {
    if prior == u64::MAX { None } else { Some(prior + 1) }
}

/// Whether an extent with `left` bytes holds another frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left > 0))]
pub(super) fn holds_frame(left: u64) -> bool {
    left != 0
}

/// `counted` is the position that the frame states, and `committed` the one that its stamp commits to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == linked(counted, next, committed, same_digest)))]
pub(super) fn link(counted: u64, next: u64, committed: u64, same_digest: bool) -> Link {
    if counted != next {
        Link::Skips
    } else if next != committed || !same_digest {
        Link::Diverges
    } else {
        Link::Follows
    }
}

/// What an extent holds behind a frame. None for a frame that is longer than what was left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == behind(left, frame)))]
pub(super) fn left_behind(left: u64, frame: u64) -> Option<u64> {
    if frame > left { None } else { Some(left - frame) }
}
