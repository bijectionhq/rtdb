//! Passive birth identity and lifecycle windows shared by callers and the cell.
//! Only a database decides expiry, from its receipt watermark or preparation clock.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Retry horizon from the issue stamp of a lifecycle key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LIFECYCLE_RETRY_MILLIS: u64 = 24 * 60 * 60 * 1_000;

/// Time from preparation to expiry of a fork whose attachment has not begun.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FORK_RESERVATION_MILLIS: i64 = 5 * 60 * 1_000;

/// Last representable timer deadline when the keeper observed preparation at `began`.
/// The timer is fixed before creating a child. A retry never extends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if began + 300_000 > i64::MAX { i64::MAX as int } else { began + 300_000 },
    out >= began,
))]
pub fn reservation_end(began: i64) -> i64 {
    if began > i64::MAX - FORK_RESERVATION_MILLIS { i64::MAX } else { began + FORK_RESERVATION_MILLIS }
}

/// Only an omitted key selects the database's own bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if provided@.len() == 0 { database@ } else { provided@ },
    out@.len() > 0,
    out@.len() <= 64 <==> provided@.len() <= 64,
))]
pub fn feed_key<'a>(provided: &'a [u8], database: &'a [u8; 16]) -> &'a [u8] {
    if provided.is_empty() { database.as_slice() } else { provided }
}
