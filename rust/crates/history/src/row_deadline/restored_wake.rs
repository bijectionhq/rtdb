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
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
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
    fn a_version_counts_also_once_its_page_is_rewritten() {
        assert!(may_have_consumed(EventOp::Put) && may_have_consumed(EventOp::Redacted));
        assert!(!may_have_consumed(EventOp::Delete) && !may_have_consumed(EventOp::Erase));
    }
}
