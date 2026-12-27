//! Who hears that the head of a database could not be read.
//!
//! `verification/verus/w34_c10_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only a caller whose grant covers the database hears the error. Any other is told nothing, as of a database that has not
/// ended.
pub open spec fn failure_told<T, E>(covered: bool, error: E) -> Result<Option<T>, E> {
    if covered { Err(error) } else { Ok(None) }
}

}

/// What a caller hears of a head that could not be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == failure_told::<T, E>(covered, error)))]
pub(super) fn tell_failure<T, E>(covered: bool, error: E) -> Result<Option<T>, E> {
    if covered { Err(error) } else { Ok(None) }
}
