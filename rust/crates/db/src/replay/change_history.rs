#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Exclusive lower bounds of the retained and already indexed change suffixes.
pub(crate) struct ChangeHistoryCoverage {
    pub(crate) retained_after: u64,
    pub(crate) indexed_after: u64,
}

impl ChangeHistoryCoverage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.retained_after <= after < self.indexed_after),
    ))]
    pub(crate) fn needs_replay(&self, after: u64) -> bool {
        self.retained_after <= after && after < self.indexed_after
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out >= self.retained_after, out >= self.indexed_after,
            out == self.retained_after || out == self.indexed_after,
    ))]
    pub(crate) fn after_floor(&self) -> u64 {
        self.retained_after.max(self.indexed_after)
    }
}
