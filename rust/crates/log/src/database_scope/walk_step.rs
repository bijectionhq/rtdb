//! Which segment of a chain holds one position.
//!
//! A walk starts at the newest segment and goes down while the position lies below the base. It asks Logkeeper for the
//! segment that the signed genesis names, and takes its end from that same genesis.
//!
//! `verification/verus/segment_walk` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Turn {
    /// The segment at hand holds the position, or its log has not reached it yet.
    Here,
    /// The segment below is asked for.
    Below,
    /// The chain begins above the position.
    BeforeChain,
}

/// `named` says that the genesis of the segment at `base` names a segment below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Here <==> base <= at,
        out is Below <==> at < base && named,
))]
pub(super) fn turn(at: u64, base: u64, named: bool) -> Turn {
    if base <= at { Turn::Here } else if named { Turn::Below } else { Turn::BeforeChain }
}
