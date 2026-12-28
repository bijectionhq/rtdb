//! Which attachment a session shares after a reopen.
//!
//! `verification/verus/w36_c05_steps` mounts this file and `rust/crates/session` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The attachment that continues the placement, or the one held before.
pub(crate) open spec fn shares<T>(continuing: Option<T>, held: T) -> T {
    match continuing {
        Some(next) => next,
        None => held,
    }
}

}

/// The attachment that the session shares: the current one if it continues the placement, else the one it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shares(continuing, held)))]
pub(super) fn shared<T>(continuing: Option<T>, held: T) -> T {
    match continuing {
        Some(next) => next,
        None => held,
    }
}
