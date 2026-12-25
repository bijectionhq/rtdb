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

/// What a walk that has ended says of the segment where it stands.
pub(super) enum Standing {
    /// Its writer still appends to it.
    Open,
    Sealed,
}

/// `hot` says that the head names a writer. A segment below the head's own has a successor, so it is sealed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Open <==> hot && !went_down))]
pub(super) fn standing(hot: bool, went_down: bool) -> Standing {
    if hot && !went_down { Standing::Open } else { Standing::Sealed }
}

/// One look at the segments that share a base. Only empty ones do, except the newest.
pub(super) enum Look {
    Found,
    /// The one below may have the same base.
    Below,
    /// No older segment has this base.
    Past,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Found <==> base == wanted && same_id,
        out is Past <==> base != wanted,
))]
pub(super) fn look(wanted: u64, base: u64, same_id: bool) -> Look {
    if base != wanted { Look::Past } else if same_id { Look::Found } else { Look::Below }
}
