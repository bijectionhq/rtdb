//! The intervals a feed can request.

#![allow(unexpected_cfgs)]

use rtdb_scalar::key_bounds::KeyBounds;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_FEED_KEY: usize = 64;

/// The byte limit applies to both endpoints, including a present upper endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> bounds.low@.len() <= 64 && (bounds.high matches Some(high) ==> high@.len() <= 64) && bounds.proper(),
    out ==> bounds.holds(bounds.low@),
))]
pub(super) fn valid(bounds: KeyBounds<'_>) -> bool {
    if bounds.low.len() > MAX_FEED_KEY { return false; }
    if let Some(high) = bounds.high {
        if high.len() > MAX_FEED_KEY { return false; }
    }
    bounds.is_proper()
}

/// Keep both endpoints of a borrowed overlap, preserving the distinction between an absent and an empty stop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == bounds.low@,
    (out.1 is None) == (bounds.high is None),
    out.1 matches Some(end) ==> bounds.stop_bytes() == Some(end@),
))]
pub(super) fn own(bounds: KeyBounds<'_>) -> (Vec<u8>, Option<Vec<u8>>) {
    let mut low = Vec::with_capacity(bounds.low.len());
    low.extend_from_slice(bounds.low);
    let end = match bounds.high {
        Some(high) => {
            let mut copy = Vec::with_capacity(high.len());
            copy.extend_from_slice(high);
            Some(copy)
        }
        None => None,
    };
    (low, end)
}
