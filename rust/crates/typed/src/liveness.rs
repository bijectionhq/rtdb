//! When a row with an expiry is live, on the caller's clock.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.live
pub open spec fn live(expires: Option<i64>, at: i64) -> bool {
    match expires {
        None => true,
        Some(end) => at < end,
    }
}
}

/// Whether a row with an optional expiry is live at `at` ([`crate::model::Row::live_at`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(expires, at),
))]
pub fn expiry_live_at(expires: Option<i64>, at: i64) -> bool {
    match expires {
        Some(end) => end > at,
        None => true,
    }
}

/// Whether time alone can still end a row that is live at `at`: a guard keeps each such row, since a later commit may find
/// it expired without an edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expires is Some && live(expires, at)),
))]
pub fn ends_by_time(expires: Option<i64>, at: i64) -> bool {
    match expires {
        Some(_) => expiry_live_at(expires, at),
        None => false,
    }
}
