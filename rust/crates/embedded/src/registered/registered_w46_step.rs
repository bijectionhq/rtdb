//! A group can advance by several samples but cannot repeat a sequence or lower bound.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (prior < sequence && newer)))]
pub(super) fn replay_advances(prior: u64, sequence: u64, newer: bool) -> bool {
    sequence > prior && newer
}
