//! Which of two points of one history comes first.
//!
//! Commits can share a system time, so versions decide wherever both points record one. A row that an old build stored records
//! only its time. A tie of times then says nothing, and each question takes the side that is safe for it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a stored event or an erase lies: its version, where it records one, and its time in microseconds.
#[derive(Clone, Copy)]
pub(crate) struct LinePoint {
    pub(crate) version: Option<u64>,
    pub(crate) time: i64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LinePoint {
    /// Whether the event can lie at `cut` or before it. A tie counts: an erase then puts a slice again that the row can still
    /// hold, and leaves none out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match (self.version, cut.version) { (Some(own), Some(end)) => own <= end, _ => self.time <= cut.time },
    ))]
    pub(super) fn is_through(self, cut: Self) -> bool {
        match (self.version, cut.version) { (Some(own), Some(end)) => own <= end, _ => self.time <= cut.time }
    }

    /// Whether the event lies before `cut` for certain. A tie does not count: a reader of some rows is told of an erase only if
    /// it could read an earlier image.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match (self.version, cut.version) { (Some(own), Some(end)) => own < end, _ => self.time < cut.time },
    ))]
    pub(super) fn is_before(self, cut: Self) -> bool {
        match (self.version, cut.version) { (Some(own), Some(end)) => own < end, _ => self.time < cut.time }
    }
}
