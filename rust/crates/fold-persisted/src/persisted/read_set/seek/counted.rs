//! How many batches of a range name a label of the read. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Default))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct CountedBatches {
    pub(super) held: u64,
    pub(super) meeting: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CountedBatches {
    /// Counts one more batch. A count that is full stays full.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).held == if old(self).held < u64::MAX { old(self).held + 1 } else { u64::MAX as int },
        final(self).meeting == if meets && old(self).meeting < u64::MAX { old(self).meeting + 1 } else { old(self).meeting as int },
    ))]
    pub(super) fn add(&mut self, meets: bool) {
        if self.held < u64::MAX { self.held += 1; }
        if meets && self.meeting < u64::MAX { self.meeting += 1; }
    }
}
