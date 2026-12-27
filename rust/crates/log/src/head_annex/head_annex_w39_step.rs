//! Whether one more lineage is stamped on a head, and the length that is written before a control.
//!
//! `verification/verus/w39_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a stamp.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Stamp {
    /// It is there already, also in a full set.
    Stands,
    Full,
    Added,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn stamped(held: bool, count: usize, limit: usize) -> Stamp {
    if held { Stamp::Stands } else if count >= limit { Stamp::Full } else { Stamp::Added }
}

}

/// A full set refuses only a stamp that it does not hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stamped(held, count, limit),
        out is Added ==> count + 1 <= limit,
))]
pub(crate) fn stamp(held: bool, count: usize, limit: usize) -> Stamp {
    if held {
        Stamp::Stands
    } else if count < limit {
        Stamp::Added
    } else {
        Stamp::Full
    }
}

/// The length of a control as the two bytes before it say it. None for one that they cannot say.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> length <= 0xffff,
        out matches Some(told) ==> told as int == length as int,
))]
pub(crate) fn told_length(length: usize) -> Option<u16> {
    if length <= 0xffff { Some(length as u16) } else { None }
}
