//! When the next page of the keeper roster is due.
//!
//! Mounted by `verification/verus/w42_a11_steps` and registered for in-place verification.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn has_time(remaining_ns: u128) -> bool { remaining_ns > 0 }

}

/// The first pass has no deadline.
/// Later pages are due at or past their deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match remaining_ns {
    None => true,
    Some(left) => !has_time(left),
}))]
pub(super) fn roster_due(remaining_ns: Option<u128>) -> bool {
    match remaining_ns {
        None => true,
        Some(left) => left == 0,
    }
}
