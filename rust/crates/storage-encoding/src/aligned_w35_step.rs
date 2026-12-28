//! Offsets on the wire, and where the bytes of a frame go when its allocation moves.
//!
//! `verification/verus/w35_c09_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a frame ends after a move, and how many bytes the allocation has to hold for it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Relocation {
    pub end: usize,
    pub grown: usize,
}

/// The stored form of a position in a frame, and none for one that four bytes cannot name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at <= u32::MAX,
    out matches Some(offset) ==> offset as int == at as int,
))]
pub(crate) fn wire_offset(at: usize) -> Option<u32> {
    if at <= u32::MAX as usize { Some(at as u32) } else { None }
}

/// Moves the bytes from `from` to the end of the `held` ones to `to`. The allocation holds both places until they are copied.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (from <= held && to + (held - from) <= usize::MAX),
    out matches Some(moved) ==> {
        &&& moved.end == to + (held - from)
        &&& moved.grown >= held
        &&& moved.grown >= moved.end
        &&& (moved.grown == held || moved.grown == moved.end)
    },
))]
pub(crate) fn relocation(held: usize, from: usize, to: usize) -> Option<Relocation> {
    if from > held {
        return None;
    }
    let length = held - from;
    if to > usize::MAX - length {
        return None;
    }
    let end = to + length;
    Some(Relocation { end, grown: if end > held { end } else { held } })
}
