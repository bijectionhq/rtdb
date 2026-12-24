//! Which stored rows of a closed unit an audit takes for missed.
//!
//! The decision of an erase by unit finds its rows through the unit index alone. A row that the index does not name keeps
//! its value and stays in view, while its unit counts as erased. So the audit reads the rows themselves and holds each row
//! of a closed unit against the whole ledger. One entry has to name it, whichever.
//!
//! `verification/verus/unnamed_row` mounts this file. The caller finds the rows, what the issuer's root shows of them and
//! what its ledgers name.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A row that carries a closed unit, as one root of the issuer stores it.
#[derive(Clone, Copy)]
pub(super) struct CarryingRow {
    pub(super) version: u64,
    /// The last version of the row's line that the issuer's own history shares.
    pub(super) shared_through: u64,
    /// An entry of the issuer or of a database that it descends from names the row.
    pub(super) named: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The row stands in the history of the issuer, and no entry names it.
pub(super) open spec fn missed(row: CarryingRow) -> bool {
    row.version <= row.shared_through && !row.named
}

}

/// Whether the entry of an erase answers for every row of its units. One that leaves rows to later entries does not: the
/// last of those closes the same units and is audited in its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (units > 0 && !rows_owed)))]
pub(super) fn answers_for_rows(units: usize, rows_owed: bool) -> bool { units > 0 && !rows_owed }

/// Whether a root that covers `covers` is asked. The decision named what its own head stored. A root from before it can still
/// store a row that a merge had dropped by then, and the review of the erase waits until no such root is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (covers >= erased_at)))]
pub(super) fn is_asked(covers: u64, erased_at: u64) -> bool { covers >= erased_at }

/// Whether the rows of a file are read. `posted` says that the unit index serves its table, `attached` that the audit searches
/// it by unit already, and `may_carry` that its unit filter admits a closed unit or that it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (posted && !attached && may_carry)))]
pub(super) fn is_read(posted: bool, attached: bool, may_carry: bool) -> bool { posted && !attached && may_carry }

/// Whether the index missed one of `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < rows@.len() && missed(#[trigger] rows@[i]),
))]
pub(super) fn any_missed(rows: &[CarryingRow]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= rows@.len(),
            forall|i: int| 0 <= i < next ==> !missed(#[trigger] rows@[i]),
        decreases rows@.len() - next,
    ))]
    while next < rows.len() {
        let row = rows[next];
        if row.version <= row.shared_through && !row.named {
            #[cfg(verus_keep_ghost)]
            proof! { assert(missed(rows@[next as int])); }
            return true;
        }
        next += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_row_of_the_issuers_history_that_no_entry_names_is_missed() {
        let row = CarryingRow { version: 7, shared_through: 7, named: false };
        assert!(any_missed(&[CarryingRow { named: true, ..row }, row]));
        assert!(!any_missed(&[CarryingRow { named: true, ..row }]));
        assert!(!any_missed(&[CarryingRow { shared_through: 6, ..row }]), "another line wrote it after the fork");
        assert!(!any_missed(&[]));
    }

    #[test]
    fn an_entry_that_leaves_its_rows_to_later_ones_answers_for_none() {
        assert!(answers_for_rows(1, false));
        assert!(is_asked(5, 5) && !is_asked(4, 5), "a root from before the erase is not asked");
        assert!(!answers_for_rows(1, true) && !answers_for_rows(0, false));
    }
}
