//! Interpret the fold's placement coordinates in the domain's half-open cell space.

#![allow(unexpected_cfgs)]

use super::PlacedRange;
use rtdb_domain::cell::CellRange;
#[cfg(verus_keep_ghost)]
use rtdb_domain::cell::end_of;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PlacedRange {
    /// Home, empty and inverted ranges have no numbered cells.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (self.edges() matches Some((lo, hi)) && lo < hi),
        out matches Some(cells) ==> cells.stands()
            && self.edges() == Some((cells.start as int, end_of(cells.end))),
    ))]
    pub fn cells(&self) -> Option<CellRange> {
        let (start, end) = self.bounds()?;
        CellRange::wide(u128::from(start), end)
    }

    /// Two nonempty ranges meet exactly when neither ends before or at the other's start.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match (self.edges(), other.edges()) {
        (Some((a, b)), Some((c, d))) => a < b && c < d && a < d && c < b,
        _ => false,
    }))]
    pub fn overlaps(&self, other: &Self) -> bool {
        let (Some(left), Some(right)) = (self.cells(), other.cells()) else { return false; };
        let meet = left.overlaps(&right);
        #[cfg(verus_keep_ghost)]
        proof! {
            if left.start < end_of(right.end) && right.start < end_of(left.end) {
                let first = if left.start <= right.start { right.start as int } else { left.start as int };
                assert(left.holds(first) && right.holds(first));
                assert(meet);
            }
        }
        meet
    }
}
