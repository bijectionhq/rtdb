//! Destruction needs both distributed custody and a durable report.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn certified(under_custody: Option<bool>) -> bool {
    under_custody == Some(true)
}
}

/// Without distributed custody no report is consulted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> certified(under_custody)))]
pub(super) fn attests(under_custody: Option<bool>) -> bool {
    match under_custody {
        Some(durable) => durable,
        None => false,
    }
}
