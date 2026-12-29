//! When a decoded catalog page leaves the cache.
//!
//! The cache counts its turns. A page is marked with the turn in which it was read, and use does not change the mark. At
//! the end of a turn every page of an earlier turn leaves, so no page stands through two ends.
//!
//! The Verus area is `page_age`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a page that was read in the turn `read_in` leaves at the end of `turn`.
pub open spec fn stale(read_in: int, turn: int) -> bool { read_in < turn }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stale(read_in as int, turn as int)))]
pub(super) const fn leaves(read_in: u64, turn: u64) -> bool { read_in < turn }
