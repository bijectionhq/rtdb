//! The result of replaying the suffix seen before a writer seals its predecessor.
//!
//! `verification/verus/w42_a04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn suffix_result<E>(read: Result<(), (bool, E)>) -> Result<(), E> {
    match read {
        Ok(()) => Ok(()),
        Err((fenced, error)) => if fenced { Ok(()) } else { Err(error) },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == suffix_result(read)))]
pub(super) fn settle_suffix<E>(read: Result<(), (bool, E)>) -> Result<(), E> {
    match read {
        Ok(()) => Ok(()),
        Err((true, _)) => Ok(()),
        Err((false, error)) => Err(error),
    }
}
