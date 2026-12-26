//! Passive birth identity and lifecycle windows shared by callers and the cell.
//! Only the cell decides expiry, from the receipt watermark or the preparation clock.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Retry horizon from the issue stamp of a lifecycle key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LIFECYCLE_RETRY_MILLIS: u64 = 24 * 60 * 60 * 1_000;

/// Time from preparation to expiry of a fork whose attachment has not begun.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FORK_RESERVATION_MILLIS: i64 = 5 * 60 * 1_000;

/// Only an omitted key selects the database's own bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if provided@.len() == 0 { database@ } else { provided@ },
    out@.len() > 0,
    out@.len() <= 64 <==> provided@.len() <= 64,
))]
pub fn feed_key<'a>(provided: &'a [u8], database: &'a [u8; 16]) -> &'a [u8] {
    if provided.is_empty() { database.as_slice() } else { provided }
}
