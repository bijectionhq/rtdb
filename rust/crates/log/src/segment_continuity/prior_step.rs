//! Identity of the predecessor named by a successor.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> id == prior && base == start))]
pub(super) fn names_prior(id: u128, prior: u128, base: u64, start: u64) -> bool {
    id == prior && base == start
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_genesis && same_log))]
pub(super) fn checkpoint_of(same_genesis: bool, same_log: bool) -> bool {
    same_genesis && same_log
}

/// A checkpoint must fence the predecessor even when a writer already certified its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> checkpoint != Some(false)))]
pub(super) fn fenced(checkpoint: Option<bool>) -> bool {
    match checkpoint { Some(sealed) => sealed, None => true }
}
