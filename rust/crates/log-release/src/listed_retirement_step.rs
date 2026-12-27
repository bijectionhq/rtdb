//! Which retirement a registered key covers.
//!
//! `verification/verus/w36_c05_steps` mounts this file and `rust/crates/log-release` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A segment and the bounds that its retirement was registered under.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Bounds {
    pub(crate) segment: u128,
    pub(crate) barrier: u64,
    pub(crate) limit: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Nothing but the registered retirement itself: other bounds were never registered, wider or narrower.
pub(crate) open spec fn same_retirement(same_database: bool, registered: Bounds, asked: Bounds) -> bool {
    same_database && registered == asked
}

}

/// Whether the ledger registered the retirement that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_retirement(same_database, registered, asked)))]
pub(crate) fn covers(same_database: bool, registered: Bounds, asked: Bounds) -> bool {
    same_database && registered.segment == asked.segment && registered.barrier == asked.barrier
        && registered.limit == asked.limit
}
