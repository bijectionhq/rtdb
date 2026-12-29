//! What the writer does between submissions: what goes ahead of a waiting publication.
//!
//! `verification/verus/writer_upkeep` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the writer knows between two publications that waited for a flush cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Gap {
    /// The next publication lets foreground writes go ahead of it.
    pub(super) yields: bool,
    /// The bytes that no flush took yet leave no room.
    pub(super) pressed: bool,
    /// A request that ends or moves the writer waits.
    pub(super) control: bool,
    /// A submission that was taken before waits, and no later one may pass it.
    pub(super) barrier: bool,
    /// No append is in flight, and the prefix can serve.
    pub(super) settled: bool,
    /// A page of row expiry is due now.
    pub(super) expiry: bool,
}

/// Whether the writer takes one more write from its queue ahead of the next publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (gap.yields && !gap.pressed && !gap.control && !gap.barrier && gap.settled && !gap.expiry),
))]
pub(super) fn takes_write(gap: Gap) -> bool {
    gap.yields && !gap.pressed && !gap.control && !gap.barrier && gap.settled && !gap.expiry
}

/// Whether a flush cut begins once the publications that waited are out. `leaves` says that a request to end or move the
/// writer waits, `wrote` that a write went between, and `due`
/// that the rows in memory passed the limit of a flush.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!leaves && settled && (wrote || due)),
))]
pub(super) fn cuts_again(leaves: bool, settled: bool, wrote: bool, due: bool) -> bool {
    !leaves && settled && (wrote || due)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_goes_ahead_only_where_nothing_stands_before_it() {
        let open = Gap { yields: true, pressed: false, control: false, barrier: false, settled: true, expiry: false };
        assert!(takes_write(open));
        for shut in [
            Gap { yields: false, ..open }, Gap { pressed: true, ..open }, Gap { control: true, ..open },
            Gap { barrier: true, ..open }, Gap { settled: false, ..open }, Gap { expiry: true, ..open },
        ] {
            assert!(!takes_write(shut), "{shut:?}");
        }
    }

    #[test]
    fn a_cut_follows_a_write_or_a_full_buffer() {
        assert!(cuts_again(false, true, true, false) && cuts_again(false, true, false, true));
        assert!(!cuts_again(false, true, false, false));
        assert!(!cuts_again(true, true, true, true));
        assert!(!cuts_again(false, false, true, true));
    }
}
