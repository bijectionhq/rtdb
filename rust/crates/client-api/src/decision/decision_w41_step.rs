//! Which decision takes the receipt of its verified record.
//!
//! `verification/verus/w41_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only a decision that was recorded has a record to verify. Any other keeps what it held.
pub(super) open spec fn held_after<T>(recorded: bool, held: Option<T>, verified: T) -> Option<T> {
    if recorded { Some(verified) } else { held }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held_after(recorded, held, verified)))]
pub(super) fn receipt_after<T>(recorded: bool, held: Option<T>, verified: T) -> Option<T> {
    if !recorded {
        return held;
    }
    Some(verified)
}
