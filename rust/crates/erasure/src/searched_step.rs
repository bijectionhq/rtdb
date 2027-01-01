//! When an erase by unit was searched for rows that the unit index missed.
//!
//! The decision of an erase names what its own head stored, so only a root at or past the erase shows whether the index missed
//! a row. The pass that runs right after the erase finds no such root: the next one comes with the next flush. That pass is
//! neither passed nor failed. Its rewrite counts, and the search stays owed until an audit has read a root that late. The
//! receipt, the review of a published receipt and the due item of the erase ask here.
//!
//! An issuer that ended may never publish such a root. Then the search ends once nothing is left to search ([`nothing_left`]).
//! That is another fact than a search: it says that no root of the issuer opens a file, and that each relative which can still
//! read one searched it.
//!
//! `verification/verus/unnamed_row` mounts this file. The caller says which roots its audit read, and that it passed.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the entry of an erase answers for every row of its units. One that leaves rows to later entries does not: the
/// last of those closes the same units and is searched and audited in its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (units > 0 && !rows_owed)))]
// lean-link: erase_review = RTDB.Erase.Review.AnswersForRows
pub(crate) fn answers_for_rows(units: usize, rows_owed: bool) -> bool { units > 0 && !rows_owed }

/// Whether a root that covers `covers` is asked. A root from before the erase can still store a row that a merge had dropped by
/// then, and the review of the erase waits until no such root is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (covers >= erased_at)))]
// lean-link: erase_review = RTDB.Erase.Review.Asked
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

/// Only the roots of a passed audit can advance the recorded search.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if passed { read } else { None }),
))]
// lean-link: erase_review = RTDB.Erase.Review.searchCredit
pub(crate) fn search_credit(passed: bool, read: Option<u64>) -> Option<u64> {
    if !passed { return None; }
    read
}

/// Whether an erase still waits for its search. `searched` is the newest root that an audit read which passed, and `gone` says
/// that the disposal of the issuer settled, so that none of its files is left, or that [`nothing_left`] was recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (units > 0 && !rows_owed && !gone && !(searched matches Some(through) && through >= erased_at)),
))]
// lean-link: erase_review = RTDB.Erase.Review.SearchOwed
pub(crate) fn search_owed(units: usize, rows_owed: bool, erased_at: u64, searched: Option<u64>, gone: bool) -> bool {
    if !answers_for_rows(units, rows_owed) || gone { return false; }
    match searched {
        Some(through) => !is_asked(through, erased_at),
        None => true,
    }
}

/// What a relative of an issuer that ended reads of the issuer's files.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Relative {
    /// It ended too and has no root, so it opens no file.
    Gone,
    /// It can read them, and its files were searched for the units of the erase: with its own entry, or under the entry of the
    /// issuer where its history holds that entry.
    Searched,
    /// It can read them, and that search is missing.
    Unsearched,
}

/// Only an ended relative has a final root reading. A missing reading cannot stand in for an empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (settled || (ended_roots matches Some(held) && !held)),
))]
// lean-link: erase_review = RTDB.Erase.Review.RelativeGone
pub(crate) fn relative_gone(settled: bool, ended_roots: Option<bool>) -> bool {
    settled || matches!(ended_roots, Some(false))
}

/// A known miss survives budget exhaustion or a later root lacking the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if unfinished && missed == 0 { None } else { Some(missed) }),
))]
// lean-link: erase_review = RTDB.Erase.Review.sharedFindings
pub(crate) fn shared_findings(missed: usize, unfinished: bool) -> Option<usize> {
    if missed > 0 || !unfinished { Some(missed) } else { None }
}

/// Missing evidence leaves the search owed. Preserve the exact count for the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out matches Ok(Relative::Searched)) == (found == Some(0usize)),
        (out matches Ok(Relative::Unsearched)) == (found is None),
        !(out matches Ok(Relative::Gone)),
        (out is Err) == (found matches Some(count) && count > 0),
        out matches Err(count) ==> count > 0 && found == Some(count),
))]
pub(crate) fn by_shared_search(found: Option<usize>) -> Result<Relative, usize> {
    match found {
        Some(0) => Ok(Relative::Searched),
        Some(count) => Err(count),
        None => Ok(Relative::Unsearched),
    }
}

/// How a relative stands that resolved the erase with an entry of its own. `closes` says that this entry closes each unit of
/// the erase, and `owed` that it still waits for its own search.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Searched) == (closes && !owed), !(out is Gone),
))]
pub(crate) fn by_own_entry(closes: bool, owed: bool) -> Relative {
    if closes && !owed { Relative::Searched } else { Relative::Unsearched }
}

/// A database of the first reading of the scope, and how it stands to the files of the issuer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Judged {
    pub(crate) database: u128,
    pub(crate) relative: Relative,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn is_judged(judged: Seq<Judged>, database: u128) -> bool {
    exists|i: int| 0 <= i < judged.len() && (#[trigger] judged[i]).database == database
}

}

/// A pending root or a birth reference can keep a file even when the listing is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live > 0 || pending > 0 || birth || listed > 0),
))]
// lean-link: erase_review = RTDB.Erase.Review.HasRoot
pub(crate) fn roots_remain(live: usize, pending: usize, birth: bool, listed: usize) -> bool {
    live != 0 || pending != 0 || birth || listed != 0
}

/// Whether the issuer itself stores nothing more and opens none of its files: it `ended`, its writers can claim no further
/// upload, none is open, and none of its `roots` is left. A lost database whose cut is not recorded keeps its claims, so a
/// writer that was cut off can still store a file after a reading that found no upload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ended && claims_closed && !open_upload && !roots),
))]
// lean-link: erase_review = RTDB.Erase.Review.IssuerOver
pub(crate) fn issuer_is_over(ended: bool, claims_closed: bool, open_upload: bool, roots: bool) -> bool {
    ended && claims_closed && !open_upload && !roots
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_judged(judged@, database)))]
fn was_judged(judged: &[Judged], database: u128) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= judged@.len(),
            forall|i: int| 0 <= i < next ==> (#[trigger] judged@[i]).database != database,
        decreases judged@.len() - next,
    ))]
    while next < judged.len() {
        if judged[next].database == database {
            #[cfg(verus_keep_ghost)]
            proof! { assert(judged@[next as int].database == database); }
            return true;
        }
        next += 1;
    }
    false
}

/// Whether nothing is left to search for an erase whose issuer published no root at or past it. The issuer is over
/// ([`issuer_is_over`]), and no relative reads files that were not searched. A relative that is searched later than the others
/// counts alike, since no row of a closed unit is written after the erase.
///
/// The fact is permanent, so it takes the scope twice. `judged` holds the first reading and `again` the one after the last
/// judgement. A fork can link while its relatives are searched and read the files over a root that its parent loses right after:
/// the parent then counts as gone, and only the second reading names the fork. The caller reads the issuer before both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (over
        && (forall|i: int| 0 <= i < judged@.len() ==> !((#[trigger] judged@[i]).relative is Unsearched))
        && (forall|i: int| 0 <= i < again@.len() ==> (#[trigger] again@[i]) == issuer || is_judged(judged@, again@[i]))),
))]
pub(crate) fn nothing_left(over: bool, issuer: u128, judged: &[Judged], again: &[u128]) -> bool {
    if !over { return false; }
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= judged@.len(),
            forall|i: int| 0 <= i < next ==> !((#[trigger] judged@[i]).relative is Unsearched),
        decreases judged@.len() - next,
    ))]
    while next < judged.len() {
        if let Relative::Unsearched = judged[next].relative {
            #[cfg(verus_keep_ghost)]
            proof! { assert(judged@[next as int].relative is Unsearched); }
            return false;
        }
        next += 1;
    }
    let mut named: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            named <= again@.len(),
            forall|i: int| 0 <= i < named ==> (#[trigger] again@[i]) == issuer || is_judged(judged@, again@[i]),
        decreases again@.len() - named,
    ))]
    while named < again.len() {
        if again[named] != issuer && !was_judged(judged, again[named]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(again@[named as int] != issuer && !is_judged(judged@, again@[named as int])); }
            return false;
        }
        named += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_settlement_or_a_final_empty_reading_excuses_the_relative() {
        assert!(!relative_gone(false, None));
        assert!(!relative_gone(false, Some(true)));
        assert!(relative_gone(false, Some(false)));
        assert!(relative_gone(true, None));
    }

    #[test]
    fn only_a_complete_shared_search_without_misses_clears_the_relative() {
        assert_eq!(by_shared_search(shared_findings(0, false)), Ok(Relative::Searched));
        assert_eq!(by_shared_search(shared_findings(0, true)), Ok(Relative::Unsearched));
        assert_eq!(by_shared_search(shared_findings(3, false)), Err(3));
        assert_eq!(by_shared_search(shared_findings(3, true)), Err(3));
        assert_eq!(by_shared_search(shared_findings(usize::MAX, true)), Err(usize::MAX));
    }

    #[test]
    fn credit_requires_both_a_passing_audit_and_a_root_covering_the_erase() {
        let owes = |passed, read| search_owed(1, false, 5, search_credit(passed, read), false);
        assert!(owes(false, Some(u64::MAX)));
        assert!(owes(true, None));
        assert!(owes(true, Some(4)));
        assert!(!owes(true, Some(5)));
        assert_eq!(search_credit(true, Some(9)), Some(9));
    }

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
    fn nothing_is_left_only_without_a_root_an_upload_and_an_unsearched_relative() {
        let empty = roots_remain(0, 0, false, 0);
        assert!(issuer_is_over(true, true, false, empty));
        assert!(!issuer_is_over(false, true, false, empty));
        assert!(!issuer_is_over(true, false, false, empty));
        assert!(!issuer_is_over(true, true, true, empty));
        for roots in [
            roots_remain(1, 0, false, 0), roots_remain(0, 1, false, 0), roots_remain(0, 0, true, 0),
            roots_remain(0, 0, false, 1), roots_remain(usize::MAX, 1, false, 0),
        ] {
            assert!(!issuer_is_over(true, true, false, roots));
        }
        let judged = |relatives: &[Relative]| -> Vec<Judged> {
            (2..).zip(relatives).map(|(database, &relative)| Judged { database, relative }).collect()
        };
        let searched = judged(&[Relative::Gone, Relative::Searched]);
        assert!(nothing_left(true, 1, &searched, &[1, 2, 3]) && nothing_left(true, 1, &[], &[1]));
        assert!(!nothing_left(false, 1, &searched, &[1, 2, 3]));
        assert!(!nothing_left(true, 1, &searched, &[1, 2, 3, 4]), "a fork was born meanwhile");
        assert!(!nothing_left(true, 1, &judged(&[Relative::Searched, Relative::Unsearched]), &[1, 2, 3]), "nobody searched its files");
        assert_eq!(by_own_entry(true, false), Relative::Searched);
        assert_eq!(by_own_entry(true, true), Relative::Unsearched, "the fork's own search is missing");
        assert_eq!(by_own_entry(false, false), Relative::Unsearched, "its entry leaves a unit out");
    }

    #[test]
    fn an_entry_that_leaves_its_rows_to_later_ones_answers_for_none() {
        assert!(answers_for_rows(1, false));
        assert!(!answers_for_rows(1, true) && !answers_for_rows(0, false));
        assert!(!search_owed(1, true, 5, None, false) && !search_owed(0, false, 5, None, false));
    }
}

/// An ended issuer still needs a search conclusion only for a covered erase that owes a search.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (covered && owes)))]
pub(crate) fn needs_conclusion(covered: bool, owes: bool) -> bool {
    covered && owes
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn neither_coverage_nor_debt_alone_ends_a_search() {
    assert!(!needs_conclusion(false, true));
    assert!(!needs_conclusion(true, false));
    assert!(needs_conclusion(true, true));
}
