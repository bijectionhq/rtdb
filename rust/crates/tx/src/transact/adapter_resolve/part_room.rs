//! How many versions of one row a part of an erase names.
//!
//! An erase that does not fit one record names its versions over several. A part that names none of them would never end the
//! erase, and one that names more than the record holds could never be written. The Verus area `erase_part` proves both
//! rules over this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many of a row's `versions` versions still fit a part of `budget` bytes that took `spent`, where the row takes `row`
/// and each version `each`. `None` leaves the row to the next part. A part that took nothing yet always takes a version, and
/// only such a part splits a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires each > 0, versions > 0,
    ensures
        out is None ==> spent > 0,
        out matches Some(named) ==> {
            &&& 0 < named <= versions
            &&& named < versions ==> spent == 0
            &&& spent + row + each * named <= budget || spent == 0 && named == 1
        },
))]
pub(super) fn versions_that_fit(budget: u64, spent: u64, row: u64, each: u64, versions: usize) -> Option<usize> {
    let rest = budget.saturating_sub(spent).saturating_sub(row);
    let room = rest / each;
    if room < versions as u64 {
        if spent != 0 { return None; }
        if room == 0 { return Some(1); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(each * room <= rest) by (nonlinear_arith) requires room == rest / each, each > 0;
        }
        return Some(room as usize);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(each * versions <= rest) by (nonlinear_arith) requires versions <= room, room == rest / each, each > 0;
    }
    Some(versions)
}
