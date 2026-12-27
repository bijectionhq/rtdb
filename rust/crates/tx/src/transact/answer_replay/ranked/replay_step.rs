//! What a replay of a ranked or aggregate read takes a table for that its head does not hold.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// No version predates generation zero.
pub open spec fn first_position(held: Option<u64>) -> u64 {
    match held { Some(generation) => generation, None => 0 }
}

}

/// The generation from which the versions of a table count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_position(held)))]
pub(crate) fn generation_of(held: Option<u64>) -> u64 {
    match held {
        Some(generation) => generation,
        None => 0,
    }
}
