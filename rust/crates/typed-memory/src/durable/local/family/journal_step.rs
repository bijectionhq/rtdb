//! Family compaction and publication guards.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (committed != checkpoint),
))]
pub(crate) fn needs_compaction(committed: u64, checkpoint: u64) -> bool {
    committed != checkpoint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (next == Some(proposed)),
))]
pub(crate) fn accepts_turn(next: Option<u64>, proposed: u64) -> bool {
    match next { Some(sequence) => sequence == proposed, None => false }
}
