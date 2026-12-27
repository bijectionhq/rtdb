//! Whether a record of the ledger is about the log that a caller holds.
//!
//! `verification/verus/w35_c01_steps` mounts this file and `rust/crates/reclaim-ledger` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn of_log(named: u128, log: u128) -> bool { named == log }
}

/// Whether the database that a record names is the one of the log. Nothing of a log is retired for a record of another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> of_log(named, log)))]
pub(crate) fn names_log(named: u128, log: u128) -> bool {
    named == log
}
