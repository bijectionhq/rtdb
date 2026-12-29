//! What becomes of each row a rewrite read.
//!
//! A rewrite asks up to six questions of a row, in the order of [`Found`]. The answer to one can show that no read of the
//! rewritten files needs the row, and the row then goes for that reason. [`fate`] decides every one of them, and [`judge`]
//! counts the row from that decision. No other code counts one, so the numbers a rewrite publishes by are those of the
//! decisions.
//!
//! What a caller finds is a premise here: that the cap, the table's last drop, the receipt's horizon and the erasure
//! mask were read right, and that a row which goes is not written. A row dropped or written against its fate leaves the
//! counts open, and the rewrite is refused.
//!
//! `verification/verus/compaction_step` mounts this file. Its law `a_rewrite_keeps_every_row` says what the reads get.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_catalog::account::{Reason, Tally};
#[cfg(verus_keep_ghost)]
use rtdb_catalog::account::{count_of, one_more};

use super::decision_step::{Disposition, emission};

/// What a rewrite found of one row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Found {
    /// Under a fork ancestor's cap, whether some of the row's valid time is `shown`. An erase applies through every cap.
    Cap { erase: bool, shown: bool },
    /// In a table that was dropped, whether the row is `dead`: written before a drop that every retained read comes after.
    /// An erase there goes too, because each row that it covers is older and goes with it.
    Generation { dead: bool },
    /// Among the rows of its level-0 file and time: whether an erase met before it covers it, whether it stays `whole`
    /// whatever the newer rows cover, and in how many parts it stays.
    SameTime { behind: bool, whole: bool, parts: u64 },
    /// In `rtdb$receipts`, whether the witnessed time has reached the receipt's horizon.
    Retry { expired: bool },
    /// Under the lineage's erasure mask, whether anything of the row stays.
    Mask { erase: bool, stays: bool },
    /// Among the rows of its entity in every input: whether an erase met before it covers it, and until when it can be
    /// current, or nothing where no read from the horizon on finds it current.
    Merged { behind: bool, erase: bool, until: Option<i64> },
}

/// What a rewrite does with a row, by one answer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fate {
    /// The next question is asked of it.
    Stays,
    /// It goes to an output, current until this instant.
    Kept(i64),
    /// It is left out.
    Left(Reason),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `found` is a reason for which the row may go, and it is `why`.
pub(crate) open spec fn excuses(why: Reason, found: Found) -> bool {
    match (why, found) {
        (Reason::Capped, Found::Cap { erase, shown }) => !erase && !shown,
        (Reason::Dropped, Found::Generation { dead }) => dead,
        (Reason::Marked, Found::SameTime { behind, whole, parts }) => behind,
        (Reason::Overwritten, Found::SameTime { behind, whole, parts }) => !behind && !whole && parts == 0,
        (Reason::Expired, Found::Retry { expired }) => expired,
        (Reason::Masked, Found::Mask { erase, stays }) => !erase && !stays,
        (Reason::Marked, Found::Merged { behind, erase, until }) => behind,
        (Reason::Superseded, Found::Merged { behind, erase, until }) => !behind && !erase && until is None,
        _ => false,
    }
}

/// The last question was asked, and nothing excuses the row.
pub(crate) open spec fn keeps(found: Found) -> bool {
    found matches Found::Merged { behind, erase, until } && !behind && (erase || until is Some)
}

/// The rows a row becomes beyond itself.
pub(crate) open spec fn added(found: Found) -> u64 {
    match found {
        Found::SameTime { behind, whole, parts } => if !behind && parts > 1 { (parts - 1) as u64 } else { 0 },
        _ => 0,
    }
}

/// What `out` says of a row is what was `found` of it.
pub(crate) open spec fn fits(out: Fate, found: Found) -> bool {
    match out {
        Fate::Left(why) => excuses(why, found),
        Fate::Kept(until) => keeps(found) && (found matches Found::Merged { behind, erase, until: seen }
            && (erase ==> until == i64::MAX) && (!erase ==> seen == Some(until))),
        Fate::Stays => !keeps(found) && forall|why: Reason| !#[trigger] excuses(why, found),
    }
}

}

/// The merge reports separately whether an earlier erase covers this row and whether this row erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (Found::Merged { behind: answer.0, erase: answer.1, until: answer.2 }),
    keeps(out) <==> (!answer.0 && (answer.1 || answer.2 is Some)),
))]
pub(crate) fn merged(answer: (bool, bool, Option<i64>)) -> Found {
    let (behind, erase, until) = answer;
    Found::Merged { behind, erase, until }
}

/// What becomes of a row by what was `found` of it. It goes only for a reason that `found` gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures fits(out, *found)))]
fn fate(found: &Found) -> Fate {
    match *found {
        Found::Cap { erase, shown } => if erase || shown { Fate::Stays } else { Fate::Left(Reason::Capped) },
        Found::Generation { dead } => if dead { Fate::Left(Reason::Dropped) } else { Fate::Stays },
        Found::SameTime { behind, whole, parts } => if behind {
            Fate::Left(Reason::Marked)
        } else if !whole && parts == 0 {
            Fate::Left(Reason::Overwritten)
        } else {
            Fate::Stays
        },
        Found::Retry { expired } => if expired { Fate::Left(Reason::Expired) } else { Fate::Stays },
        Found::Mask { erase, stays } => if erase || stays { Fate::Stays } else { Fate::Left(Reason::Masked) },
        Found::Merged { behind, erase, until } => if behind {
            Fate::Left(Reason::Marked)
        } else {
            // A rewrite has no authority to elide a marker, and its inputs already carry the applied lineage mask.
            match emission(erase, 0, None, false, until) {
                Disposition::Current => Fate::Kept(i64::MAX),
                Disposition::RouteAt(time) => Fate::Kept(time),
                Disposition::MarkerBelow | Disposition::Masked | Disposition::Invisible => Fate::Left(Reason::Superseded),
            }
        },
    }
}

/// The [`fate`] of a row by what was `found` of it, and `tally` with that fate counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fits(out.1, *found),
    forall|why: Reason| #[trigger] count_of(out.0, why)
        == if excuses(why, *found) { one_more(count_of(tally, why)) } else { count_of(tally, why) },
    out.0.kept == if keeps(*found) { one_more(tally.kept) } else { tally.kept },
    out.0.read == tally.read,
    tally.split + added(*found) <= u64::MAX ==> out.0.split == tally.split + added(*found),
))]
pub(crate) fn judge(tally: Tally, found: &Found) -> (Tally, Fate) {
    let decided = fate(found);
    let counted = match &decided {
        Fate::Left(why) => tally.leaving(why),
        Fate::Kept(_) => tally.keeping(),
        Fate::Stays => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!excuses(Reason::Marked, *found)); }
            match *found {
                Found::SameTime { behind: _, whole: _, parts } => if parts > 1 { tally.parting(parts - 1) } else { tally },
                _ => tally,
            }
        }
    };
    (counted, decided)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_goes_only_for_what_was_found_of_it() {
        assert_eq!(fate(&merged((false, false, Some(7)))), Fate::Kept(7));
        assert_eq!(fate(&merged((false, false, None))), Fate::Left(Reason::Superseded));
        assert_eq!(fate(&merged((false, true, None))), Fate::Kept(i64::MAX));
        assert_eq!(fate(&merged((true, false, Some(7)))), Fate::Left(Reason::Marked));
        assert_eq!(fate(&merged((true, true, Some(7)))), Fate::Left(Reason::Marked));
        assert_eq!(fate(&Found::Cap { erase: true, shown: false }), Fate::Stays, "an erase applies through a cap");
        assert_eq!(fate(&Found::Mask { erase: true, stays: false }), Fate::Stays, "no mask takes an erase");
        assert_eq!(fate(&Found::Generation { dead: false }), Fate::Stays);
        assert_eq!(fate(&Found::Generation { dead: true }), Fate::Left(Reason::Dropped));
        assert_eq!(fate(&Found::SameTime { behind: false, whole: true, parts: 0 }), Fate::Stays);
        assert_eq!(fate(&Found::SameTime { behind: false, whole: false, parts: 0 }), Fate::Left(Reason::Overwritten));
    }

    #[test]
    fn each_row_is_counted_once_under_the_reason_it_went_for() {
        let found = [
            Found::Cap { erase: false, shown: false },
            Found::Generation { dead: true },
            Found::SameTime { behind: false, whole: false, parts: 0 },
            Found::SameTime { behind: true, whole: false, parts: 0 },
            Found::Retry { expired: true },
            Found::Mask { erase: false, stays: false },
            Found::Merged { behind: true, erase: false, until: None },
            Found::Merged { behind: false, erase: false, until: None },
            Found::Merged { behind: false, erase: false, until: Some(3) },
            // Three parts, each kept.
            Found::SameTime { behind: false, whole: false, parts: 3 },
            Found::Merged { behind: false, erase: false, until: Some(3) },
            Found::Merged { behind: false, erase: false, until: Some(3) },
            Found::Merged { behind: false, erase: false, until: Some(3) },
        ];
        let tally = found.into_iter().fold(Tally::default().reading(10), |tally, found| judge(tally, &found).0);
        assert_eq!(tally, Tally {
            read: 10, split: 2, kept: 4, capped: 1, overwritten: 1, expired: 1, masked: 1, marked: 2, superseded: 1,
            dropped: 1,
        });
        assert!(rtdb_catalog::account::closes(&[tally], 4));
    }
}
