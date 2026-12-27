//! What a session keeps of the moves that its answers name.
//!
//! `verification/verus/w38_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The latest generation that an answer has named. A delayed answer names an earlier one.
pub(super) open spec fn latest(held: Option<u64>, named: u64) -> u64 {
    match held {
        Some(known) => if known > named { known } else { named },
        None => named,
    }
}

}

/// The lower bound on routing after an answer that names `named`. It never goes back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == latest(held, named)))]
pub(super) fn raised(held: Option<u64>, named: u64) -> u64 {
    match held {
        Some(known) => if known > named { known } else { named },
        None => named,
    }
}
