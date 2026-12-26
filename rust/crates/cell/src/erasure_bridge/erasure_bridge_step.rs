//! What a domain's collection makes of the terminal decision of a parked database.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a terminal decision retains the root of a database. `answer` is `None` in a domain that keeps no such decisions,
/// which retains none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> answer == Some(true)))]
pub(super) fn retains_root(answer: Option<bool>) -> bool {
    match answer {
        Some(retains) => retains,
        None => false,
    }
}
