//! Row visibility on the caller's clock.
use crate::{liveness::expiry_live_at, model::Row};
#[cfg(all(verus_keep_ghost, typed_area))]
use {crate::liveness::live, vstd::prelude::*};

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl Row {
    /// Reads and writes both treat the row as absent at its expiry,
    /// even if the sweep has not removed it yet.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        ensures out == live(self.expires, at),
    ))]
    pub fn live_at(&self, at: i64) -> bool { expiry_live_at(self.expires, at) }
}
