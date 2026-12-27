//! Which restores an erase refuses once its ledger entry is retired.
//!
//! The masks of a retired erase name none of its rows. A restore below such an erase could bring back a deadline or a change
//! interest of a row that is gone, and nobody could tell which.
//! `verification/verus/retired_erase` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A restore to `at` lies above every erase that nothing names any more, and `at` is still kept.
pub open spec fn reachable(at: u64, unnamed: u64, floor: u64) -> bool { floor <= at && unnamed < at }

}

/// Whether a restore to `cut` can undo an erase that nothing names any more, because its ledger entry is retired. `unnamed` is
/// the last version of this history at which such an erase can have taken effect. A cut at that version counts as well, as for
/// all other work that needs the entries of a ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cut <= unnamed))]
pub fn loses_names(cut: u64, unnamed: u64) -> bool { cut <= unnamed }

/// The earliest version to which a restore still goes, where the database keeps its versions from `floor` to `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(at) ==> at <= head && reachable(at, unnamed, floor)
        && forall|other: u64| #[trigger] reachable(other, unnamed, floor) ==> at <= other,
    out is None ==> forall|other: u64| #[trigger] reachable(other, unnamed, floor) ==> head < other,
))]
pub fn earliest_restore(unnamed: u64, floor: u64, head: u64) -> Option<u64> {
    if unnamed >= head || floor > head {
        None
    } else if unnamed < floor {
        Some(floor)
    } else {
        Some(unnamed + 1)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_restore_goes_back_to_the_first_kept_version_after_the_last_erase_that_nothing_names() {
        assert_eq!([3, 7, 8].map(|cut| loses_names(cut, 7)), [true, true, false]);
        assert_eq!(earliest_restore(7, 2, 9), Some(8));
        assert_eq!(earliest_restore(7, 9, 9), Some(9));
        assert_eq!([earliest_restore(9, 2, 9), earliest_restore(7, 10, 9), earliest_restore(u64::MAX, 0, u64::MAX)], [None; 3]);
    }
}
