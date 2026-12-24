#![allow(unexpected_cfgs)]

//! Row liveness and its equivalent typed predicate on the caller's clock.

use crate::{
    filter::{Column, Compare, Filter},
    liveness::expiry_live_at,
    model::{Row, Value},
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {crate::liveness::live, vstd::prelude::*};

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Row {
    /// Reads and writes both treat the row as absent at its expiry,
    /// even if the sweep has not removed it yet.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out == live(self.expires, at),
    ))]
    pub fn live_at(&self, at: i64) -> bool { expiry_live_at(self.expires, at) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Filter {
    /// The row is unexpired at `now`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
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
