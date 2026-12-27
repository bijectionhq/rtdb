//! Whose tokens a database seals, and how many bytes the payload of each may have.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether evidence is of the database that seals it. Each id is read in the order of its bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> stated != own))]
pub(super) fn is_own(stated: u128, own: u128) -> bool {
    stated == own
}
