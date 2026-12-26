//! Which archived birth a reader may open: one of a lineage that its caller admits, whose own proof holds.
//!
//! `verification/verus/w28_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A birth of a lineage that the caller does not admit reads as none.
pub(super) open spec fn seen<T>(found: Option<T>, admits: bool) -> Option<T> {
    if admits { found } else { None }
}

/// A birth whose proof fails is an error, and never reads as none.
pub(super) open spec fn answer<T, E>(birth: T, verdict: Result<(), E>) -> Result<Option<T>, E> {
    match verdict {
        Ok(_) => Ok(Some(birth)),
        Err(error) => Err(error),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seen(found, admits)))]
pub(super) fn admitted<T>(found: Option<T>, admits: bool) -> Option<T> {
    if admits { found } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answer(birth, verdict)))]
pub(super) fn opened<T, E>(birth: T, verdict: Result<(), E>) -> Result<Option<T>, E> {
    match verdict {
        Ok(()) => Ok(Some(birth)),
        Err(error) => Err(error),
    }
}
