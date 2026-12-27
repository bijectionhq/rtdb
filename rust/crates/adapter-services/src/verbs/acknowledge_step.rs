//! Ordering complete and partial change cursors.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the event that one cursor ends at stands to the event of another cursor in the same commit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reach {
    /// The first cursor ends its commit.
    Whole,
    /// The first cursor ends at an event, and the other ends the commit.
    Part,
    /// Both end at an event, and the first is not before the other.
    Reaches,
    Short,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covered(through: u64, after: u64, reach: Reach) -> bool {
    through > after || (through == after && (reach is Whole || reach is Reaches))
}

} // verus!

/// Whether the cursor at `through` covers the one at `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covered(through, after, reach)))]
pub(super) fn covers(through: u64, after: u64, reach: Reach) -> bool {
    if through != after {
        return through > after;
    }
    match reach {
        Reach::Whole | Reach::Reaches => true,
        Reach::Part | Reach::Short => false,
    }
}
