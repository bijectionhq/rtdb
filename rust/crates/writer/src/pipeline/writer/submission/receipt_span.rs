//! When a receipt read at an older position still holds at a newer one. `verification/verus/receipt_span` mounts this file.
//!
//! A write that is told "no receipt" is applied. So a read moves forward only over writes that were all looked at, and only if
//! none of them wrote the receipt or may have.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The writes above `from`, through `through`, that were looked at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Examined {
    pub(super) from: u64,
    pub(super) through: u64,
    /// The newest of them that may have changed any receipt, or zero.
    pub(super) any: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Examined {
    /// Whether every write above a read at `read_at` was looked at, and there is one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.from <= read_at && read_at < self.through)))]
    pub(super) fn covers(self, read_at: u64) -> bool { self.from <= read_at && read_at < self.through }

    /// Whether a receipt read at `read_at` is the same at `through`. `written` is the newest write looked at that names it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.from <= read_at && read_at < self.through && self.any <= read_at
            && match written { Some(at) => at <= read_at, None => true }),
    ))]
    pub(super) fn untouched(self, read_at: u64, written: Option<u64>) -> bool {
        self.covers(read_at) && self.any <= read_at && match written { Some(at) => at <= read_at, None => true }
    }
}
