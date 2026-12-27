//! What bounds the clock of a claim, and which orders a write basis leaves out.
//!
//! `verification/verus/w32_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time of a bound as a signed one, or the greatest such time.
pub(super) open spec fn signed(behind: u64) -> int {
    if behind <= i64::MAX { behind as int } else { i64::MAX as int }
}

}

/// How far a clock may be behind, as a signed time. It is never negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == signed(behind), 0 <= out))]
pub(super) fn signed_bound(behind: u64) -> i64 {
    if behind <= i64::MAX as u64 { behind as i64 } else { i64::MAX }
}

/// Whether an order names a speculative basis for a request that writes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!names_basis || !validates)))]
pub(super) fn lacks_write(names_basis: bool, validates: bool) -> bool {
    names_basis && validates
}
