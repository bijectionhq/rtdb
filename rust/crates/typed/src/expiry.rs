#![allow(unexpected_cfgs)]

//! Row liveness and its equivalent typed predicate on the caller's clock.

use crate::{
    filter::{Column, Compare, Filter},
    model::{Row, Value},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn live(expires: Option<i64>, at: i64) -> bool {
    match expires {
        None => true,
        Some(end) => at < end,
    }
}
}

/// Whether a row with an optional expiry is live at `at` ([`Row::live_at`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(expires, at),
))]
pub fn expiry_live_at(expires: Option<i64>, at: i64) -> bool {
    match expires {
        Some(end) => end > at,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Row {
    /// Reads and writes both treat the row as absent at its expiry,
    /// even if the sweep has not removed it yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == live(self.expires, at),
    ))]
    pub fn live_at(&self, at: i64) -> bool { expiry_live_at(self.expires, at) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Filter {
    /// The row is unexpired at `now`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.live_term() == Some(now),
            forall|expires: Option<i64>| #[trigger] out.matches_expiry(expires) == live(expires, now),
    ))]
    pub fn live_at(now: i64) -> Self {
        Self::Or(vec![
            Self::IsNull(Column::Expires),
            Self::Compare { column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(now) },
        ])
    }
}
