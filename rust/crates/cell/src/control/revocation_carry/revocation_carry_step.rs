//! How the pace of the carry and the patience of its alarm fit together.
//!
//! `verification/verus/w25_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn paced(every: u64, patience: u64) -> bool { 0 < every < patience }

}

/// Whether a carry that failed once is tried again before an operator hears of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> paced(every, patience)))]
pub(crate) const fn tries_again_first(every: u64, patience: u64) -> bool { every != 0 && every < patience }
