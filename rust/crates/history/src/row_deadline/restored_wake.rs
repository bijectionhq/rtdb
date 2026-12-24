//! Which rows a restore wakes the reactions of.
//!
//! A restore returns the reactions to what they had consumed at its cut, and an erase above the cut still masks what they
//! read there. The erase woke them in the undone history, so the restore wakes them again. Where nothing names the place any
//! more, the restore tells the whole enrollment of a loss instead.
//! `verification/verus/restored_wake` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::time::EventOp;

/// Whether the reactions of a row's place may have consumed the payload of one version of it, where `held` is what the files
/// hold of the version without the erase masks. A rewrite after an erase leaves the version without its payload.
///
/// A restore wakes for a row that an erase names if this holds of any version at or below the cut: a row can have several
/// valid times, and an older version too was shown once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held is Put || held is Redacted,
))]
pub fn may_have_consumed(held: EventOp) -> bool {
    match held {
        EventOp::Put | EventOp::Redacted => true,
        EventOp::Delete | EventOp::Erase => false,
    }
}

/// Whom a restore tells of a row that an erase names.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Told {
    /// The reactions of its place.
    Place,
    /// Every enrollment on its table, without a place.
    Enrollments,
    Nobody,
}

/// Whom a restore tells of one row that an erase names. `consumed` and `keyed` are what the files still hold at the cut: a
/// version that the reactions may have consumed, and the row's key. `since_cut` says that an erase above the cut can have
/// taken a version from there. Files that lost every version of the row cannot tell whether it stood at the cut, so the
/// enrollments are told of a row that was put and erased above the cut as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Place <==> consumed && keyed,
    out is Enrollments <==> !(consumed && keyed) && since_cut,
))]
pub fn told_of(consumed: bool, keyed: bool, since_cut: bool) -> Told {
    if consumed && keyed {
        Told::Place
    } else if since_cut {
        Told::Enrollments
    } else {
        Told::Nobody
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A restore to `at` undoes the wake of no erase that nothing names any more, and `at` is still kept.
pub open spec fn reachable(at: u64, unnamed: u64, floor: u64) -> bool { floor <= at && unnamed < at }

}

/// Whether a restore to `cut` can undo the wake of an erase that nothing names any more, because its ledger entry is retired.
/// `unnamed` is the last version of this history at which such an erase can have taken effect. A cut at that version counts
/// as well, as for all other work that needs the entries of a ledger.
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

/// Whether a firing that names `stated` settles the loss of its enrollment, which is `owed`: only if it names exactly that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owed == stated))]
pub fn settles(owed: u64, stated: u64) -> bool { owed == stated }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_row_that_nothing_names_is_told_to_the_enrollments() {
        assert_eq!(told_of(true, true, true), Told::Place);
        for (consumed, keyed) in [(true, false), (false, false), (false, true)] {
            assert_eq!(told_of(consumed, keyed, true), Told::Enrollments);
            assert_eq!(told_of(consumed, keyed, false), Told::Nobody, "its reactions had seen the erase at the cut");
        }
    }

    #[test]
    fn a_restore_goes_back_to_the_first_kept_version_after_the_last_erase_that_nothing_names() {
        assert_eq!([3, 7, 8].map(|cut| loses_names(cut, 7)), [true, true, false]);
        assert_eq!(earliest_restore(7, 2, 9), Some(8));
        assert_eq!(earliest_restore(7, 9, 9), Some(9));
        assert_eq!([earliest_restore(9, 2, 9), earliest_restore(7, 10, 9), earliest_restore(u64::MAX, 0, u64::MAX)], [None; 3]);
    }

    #[test]
    fn a_version_counts_also_once_its_page_is_rewritten() {
        assert!(may_have_consumed(EventOp::Put) && may_have_consumed(EventOp::Redacted));
        assert!(!may_have_consumed(EventOp::Delete) && !may_have_consumed(EventOp::Erase));
    }
}
