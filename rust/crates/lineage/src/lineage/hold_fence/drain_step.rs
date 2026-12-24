//! When a gate stops to wait for the publication of an ancestor's erase whose fence instance is gone.
//!
//! The instance goes after the mark of the issuer covers the erase, or after the issuer ended without publishing it. A gate
//! that opened before it knows which of the two holds would let a write past an erase. Verus area `closed_mark_gate`.

#![allow(unexpected_cfgs)]

use rtdb_value::algebra::join;
#[cfg(verus_keep_ghost)]
use rtdb_value::algebra::join::mark_covers;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An ancestor's masking mark as one read found it. A closed mark never moves again.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct ReadMark {
    pub erase: Option<u64>,
    pub closed: bool,
}

/// Whether the wait for the erase at `published` is over. A mark that covers it ends the wait, because the same renewal reads
/// what the erase closed. A closed mark below it proves only that nobody will publish the erase any more. So it ends the wait
/// only where the issuer's stored record says that each living relative is `flagged` with what it never published.
#[cfg_attr(verus_keep_ghost, verus_spec(over => ensures
    over && !mark_covers(read.erase, Some(published)) ==> read.closed && flagged,
    mark_covers(read.erase, Some(published)) ==> over,
    read.closed && flagged ==> over,
))]
pub(crate) fn drained(read: ReadMark, published: u64, flagged: bool) -> bool {
    join::reaches(read.erase, Some(published)) || (read.closed && flagged)
}
