//! What the start of a process says about the directories that dead processes left.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cleanup<E> {
    /// There was nothing to remove, so nothing is said.
    Quiet,
    Removed(usize),
    Failed(E),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn cleaned<E>(swept: Result<usize, E>) -> Cleanup<E> {
    match swept {
        Ok(directories) => if directories == 0 { Cleanup::Quiet } else { Cleanup::Removed(directories) },
        Err(error) => Cleanup::Failed(error),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cleaned(swept)))]
pub(super) fn cleanup<E>(swept: Result<usize, E>) -> Cleanup<E> {
    match swept {
        Ok(0) => Cleanup::Quiet,
        Ok(count) => Cleanup::Removed(count),
        Err(error) => Cleanup::Failed(error),
    }
}
