//! Which bounds narrow the partition of a file.
//!
//! `verification/verus/w36_c04_steps` mounts this file and `rust/crates/query-scan` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn narrowing<R>(recorded: Option<R>, partition: R) -> R {
    match recorded { Some(bounds) => bounds, None => partition }
}

}

/// The bounds that a file records, or its whole partition where its summary records none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == narrowing(recorded, partition)))]
pub(super) fn recorded_or<R>(recorded: Option<R>, partition: R) -> R {
    match recorded {
        Some(bounds) => bounds,
        None => partition,
    }
}
