//! How many arguments an embedded query says that it takes.
//!
//! `verification/verus/w41_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A function without parameters takes none, which is not the same as being no function.
pub(super) open spec fn counted<T>(parameters: Option<&[T]>) -> Option<usize> {
    match parameters {
        Some(named) => Some(named@.len() as usize),
        None => None,
    }
}

}

/// The arity of a query whose function names `parameters`, or none for a query that is no function.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(parameters)))]
pub(super) fn arity_of<T>(parameters: Option<&[T]>) -> Option<usize> {
    match parameters {
        Some(held) => {
            let count = held.len();
            Some(count)
        }
        None => None,
    }
}
