//! What a statement reports of the time that its cut took.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The longest time where `elapsed` has more digits than the report.
pub(crate) open spec fn reported(elapsed: u128) -> u64 {
    if elapsed <= u64::MAX { elapsed as u64 } else { u64::MAX }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reported(elapsed)))]
pub(crate) fn micros(elapsed: u128) -> u64 {
    if elapsed > u64::MAX as u128 { u64::MAX } else { elapsed as u64 }
}
