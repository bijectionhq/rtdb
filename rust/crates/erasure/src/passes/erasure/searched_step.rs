//! When an erase by unit was searched for rows that the unit index missed.
//!
//! The decision of an erase names what its own head stored, so only a root at or past the erase shows whether the index missed
//! a row. The pass that runs right after the erase finds no such root: the next one comes with the next flush. That pass is
//! neither passed nor failed. Its rewrite counts, and the search stays owed until an audit has read a root that late. The
//! receipt, the review of a published receipt and the due item of the erase ask here.
//!
//! `verification/verus/unnamed_row` mounts this file. The caller says which roots its audit read, and that it passed.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the entry of an erase answers for every row of its units. One that leaves rows to later entries does not: the
/// last of those closes the same units and is searched and audited in its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (units > 0 && !rows_owed)))]
pub(crate) fn answers_for_rows(units: usize, rows_owed: bool) -> bool { units > 0 && !rows_owed }

/// Whether a root that covers `covers` is asked. A root from before the erase can still store a row that a merge had dropped by
/// then, and the review of the erase waits until no such root is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (covers >= erased_at)))]
pub(crate) fn is_asked(covers: u64, erased_at: u64) -> bool { covers >= erased_at }

/// The newest root that a search read, once it has also read the one that covers `covers`. A root from before the erase adds
/// nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if covers < erased_at || (before matches Some(newest) && newest >= covers) { before } else { Some(covers) }),
))]
pub(crate) fn read_through(before: Option<u64>, covers: u64, erased_at: u64) -> Option<u64> {
    if !is_asked(covers, erased_at) { return before; }
    match before {
        Some(newest) if newest >= covers => before,
        _ => Some(covers),
    }
}

/// Whether an erase still waits for its search. `searched` is the newest root that an audit read which passed, and `gone` says
/// that the disposal of the issuer settled, so that none of its files is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (units > 0 && !rows_owed && !gone && !(searched matches Some(through) && through >= erased_at)),
))]
pub(crate) fn search_owed(units: usize, rows_owed: bool, erased_at: u64, searched: Option<u64>, gone: bool) -> bool {
    if !answers_for_rows(units, rows_owed) || gone { return false; }
    match searched {
        Some(through) => !is_asked(through, erased_at),
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_root_at_or_past_the_erase_ends_its_search() {
        assert_eq!(read_through(None, 4, 5), None, "a root from before the erase is not asked");
        assert_eq!(read_through(None, 5, 5), Some(5));
        assert_eq!(read_through(Some(9), 6, 5), Some(9));
        assert!(search_owed(1, false, 5, None, false) && search_owed(1, false, 5, Some(4), false));
        assert!(!search_owed(1, false, 5, Some(5), false));
        assert!(!search_owed(1, false, 5, None, true), "a disposed issuer keeps no file");
    }

    #[test]
    fn an_entry_that_leaves_its_rows_to_later_ones_answers_for_none() {
        assert!(answers_for_rows(1, false));
        assert!(!answers_for_rows(1, true) && !answers_for_rows(0, false));
        assert!(!search_owed(1, true, 5, None, false) && !search_owed(0, false, 5, None, false));
    }
}
