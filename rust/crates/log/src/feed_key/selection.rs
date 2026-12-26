//! The intervals a feed can request.

#![allow(unexpected_cfgs)]

use rtdb_value::key_bounds::KeyBounds;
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
