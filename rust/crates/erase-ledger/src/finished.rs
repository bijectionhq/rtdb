//! By which answers of the ledger an erase counts as finished: every erase through a position has its receipt, every database
//! of its scope is discharged, and nothing is left to write about a puncture.
//!
//! Verus area `finished_erase`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An erase that the ledger lists. `owes` is its legal deadline while no receipt of it is published.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Listed {
    pub at: u64,
    pub owes: Option<i64>,
}

/// What a ledger says of the erases through one position.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Through {
    /// Each of them settled.
    Settled,
    /// `due` is the earliest deadline owed. `settled` stops just before the first owed position, capped at the request.
    Owed { due: i64, settled: u64 },
    /// The mark is below the position, so the ledger may lack an erase through there.
    NotEntered,
}

/// The kind of evidence that a member database is done with an erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Evidence {
    /// Its files are audited through the erase.
    Covered,
    /// A pass claimed it, and rewrote it or found it clear, what it staged included.
    Claimed,
    Disposed,
}

/// One database of the scope of an erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Member {
    pub issuer: bool,
    pub evidence: Option<Evidence>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn reached(mark: Option<u64>, asked: u64) -> bool {
    match mark { Some(mark) => asked <= mark, None => false }
}

/// `due` is a deadline of the first `n` erases that is still owed, and none of them is due earlier.
pub open spec fn earliest(listed: Seq<Listed>, n: int, due: i64) -> bool {
    &&& exists|i: int| 0 <= i < n && (#[trigger] listed[i]).owes == Some(due)
    &&& forall|i: int| 0 <= i < n ==> match (#[trigger] listed[i]).owes { Some(other) => due <= other, None => true }
}

/// None of the first `n` erases that stands below `first` is owed.
pub open spec fn settled_below(listed: Seq<Listed>, n: int, first: u64) -> bool {
    forall|i: int| 0 <= i < n && (#[trigger] listed[i]).at < first ==> listed[i].owes is None
}

/// An actual unpaid entry bounds the prefix. Its deadline need not be the earliest deadline.
pub open spec fn first_owed(listed: Seq<Listed>, n: int, first: u64) -> bool {
    &&& settled_below(listed, n, first)
    &&& exists|i: int| 0 <= i < n && (#[trigger] listed[i]).at == first && listed[i].owes is Some
}

/// A positive first debt bounds progress strictly. Zero cannot justify any progress.
// lean-link: finished_erase = RTDB.Erase.Ledger.settledPrefix
pub open spec fn settled_prefix_spec(asked: nat, first: nat, settled: nat) -> bool {
    if first == 0 {
        settled == 0
    } else {
        settled <= asked && settled < first && (settled == asked || settled + 1 == first)
    }
}

/// Each of the first `n` erases settled.
pub open spec fn all_settled(listed: Seq<Listed>, n: int) -> bool {
    forall|i: int| 0 <= i < n ==> (#[trigger] listed[i]).owes is None
}

/// Each erase through the position settled. No erase stands at zero.
pub open spec fn settled_through(listed: Seq<Listed>, through: u64) -> bool {
    forall|i: int| 0 <= i < listed.len() && 0 < (#[trigger] listed[i]).at <= through ==> listed[i].owes is None
}

pub open spec fn is_done(claims: bool, member: Member) -> bool {
    match member.evidence {
        None => false,
        Some(Evidence::Covered) => !claims || member.issuer,
        Some(Evidence::Claimed) => true,
        Some(Evidence::Disposed) => true,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        settled_prefix_spec(asked as nat, first as nat, out as nat),
        out <= asked,
        first > 0 ==> out < first,
        first == 0 ==> out == 0,
))]
fn settled_prefix(asked: u64, first: u64) -> u64 {
    let below = if first == 0 { 0 } else { first - 1 };
    if below < asked { below } else { asked }
}

/// What the ledger says of the erases through `asked`. `mark` is the newest erase that it accounts for, and `listed` holds each
/// one through `asked` of which it is not known yet that it settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Through::Settled => reached(mark, asked) && all_settled(listed@, listed@.len() as int),
        Through::Owed { due, settled } => reached(mark, asked) && earliest(listed@, listed@.len() as int, due)
            && settled <= asked && settled_through(listed@, settled)
            && (exists|first: u64| #[trigger] first_owed(listed@, listed@.len() as int, first)
                && settled_prefix_spec(asked as nat, first as nat, settled as nat)),
        Through::NotEntered => !reached(mark, asked),
    },
))]
pub fn through(asked: u64, mark: Option<u64>, listed: &[Listed]) -> Through {
    let entered = match mark { Some(mark) => asked <= mark, None => false };
    if !entered { return Through::NotEntered; }
    let mut owed: Option<(i64, u64)> = None;
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= listed@.len(),
            match owed {
                None => all_settled(listed@, n as int),
                Some((due, first)) => earliest(listed@, n as int, due) && first_owed(listed@, n as int, first),
            },
        decreases listed@.len() - n,
    ))]
    while n < listed.len() {
        let erase = listed[n];
        if let Some(due) = erase.owes {
            owed = match owed {
                None => Some((due, erase.at)),
                Some((least, first)) => Some((
                    if due < least { due } else { least },
                    if erase.at < first { erase.at } else { first },
                )),
            };
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(listed@[n as int] == erase); }
        n += 1;
    }
    match owed {
        None => Through::Settled,
        Some((due, first)) => {
            let settled = settled_prefix(asked, first);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(first_owed(listed@, listed@.len() as int, first));
                assert(settled_below(listed@, listed@.len() as int, first));
            }
            Through::Owed { due, settled }
        }
    }
}

/// Whether a descendant needs its own claim. An erase that closes `units` can have left rows that a descendant staged, and
/// coverage speaks of files alone. An entry that `resolves` another member's erase is not one of a family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (units > 0 && resolves == 0)))]
pub fn needs_claims(units: usize, resolves: usize) -> bool {
    units > 0 && resolves == 0
}

/// Whether every database of a scope is done with its erase. A scope names one at least.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (members@.len() > 0 && forall|i: int| 0 <= i < members@.len() ==> is_done(claims, #[trigger] members@[i])),
))]
pub fn is_discharged(claims: bool, members: &[Member]) -> bool {
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= members@.len(),
            forall|i: int| 0 <= i < n ==> is_done(claims, #[trigger] members@[i]),
        decreases members@.len() - n,
    ))]
    while n < members.len() {
        let member = members[n];
        let done = match member.evidence {
            None => false,
            Some(Evidence::Covered) => !claims || member.issuer,
            Some(Evidence::Claimed) => true,
            Some(Evidence::Disposed) => true,
        };
        if !done {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!is_done(claims, members@[n as int])); }
            return false;
        }
        n += 1;
    }
    n > 0
}

/// What is still to be written before the log of a database shows the punctures of an erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: finished_erase
pub enum PunctureLeft {
    Nothing,
    /// The record in the log. The writer finds it by the marker.
    Record,
    /// The marker as well. Without it no writer knows of the record.
    MarkerAndRecord,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: finished_erase = RTDB.Erase.Ledger.punctureTrace
pub open spec fn may_have_punctured_spec(marked: bool, swept: nat, unfinished: bool) -> bool {
    marked || unfinished || swept > 0
}

// lean-link: finished_erase = RTDB.Erase.Ledger.punctureDebt
pub open spec fn puncture_left_spec(marked: bool, swept: nat, unfinished: bool, carried: bool) -> PunctureLeft {
    if !carried && may_have_punctured_spec(marked, swept, unfinished) {
        if marked { PunctureLeft::Record } else { PunctureLeft::MarkerAndRecord }
    } else {
        PunctureLeft::Nothing
    }
}
}

/// Whether some pass of an erase may have punctured. Each trace is enough: the marker, the work that a pass recorded, or the
/// intent of an `unfinished` pass, which stopped before it recorded either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == may_have_punctured_spec(marked, swept as nat, unfinished),
    out == (marked || swept > 0 || unfinished),
))]
pub fn may_have_punctured(marked: bool, swept: u64, unfinished: bool) -> bool {
    marked || swept > 0 || unfinished
}

/// What is left for the log of one database that carries the record, or does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == puncture_left_spec(marked, swept as nat, unfinished, carried),
        match out {
            PunctureLeft::Nothing => carried || !(marked || swept > 0 || unfinished),
            PunctureLeft::Record => marked && !carried,
            PunctureLeft::MarkerAndRecord => !marked && !carried && (swept > 0 || unfinished),
        },
))]
pub fn puncture_left(marked: bool, swept: u64, unfinished: bool, carried: bool) -> PunctureLeft {
    if carried || !may_have_punctured(marked, swept, unfinished) {
        PunctureLeft::Nothing
    } else if marked {
        PunctureLeft::Record
    } else {
        PunctureLeft::MarkerAndRecord
    }
}

/// The checked facts of an archived purge receipt. Every fact must hold before the receipt counts as settled.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ReceiptCheck {
    pub same_erase: bool,
    pub replica_matches: bool,
    pub issuer_first: bool,
    pub rest_sorted: bool,
    pub log_line_settled: bool,
    pub has_family_mask: bool,
    pub not_retired: bool,
    pub settlement_covers: bool,
    pub observed_after_erased: bool,
    pub record_before_observed: bool,
}

/// Whether an archived receipt satisfies every settlement requirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        c.same_erase && c.replica_matches && c.issuer_first && c.rest_sorted
        && c.log_line_settled && c.has_family_mask && c.not_retired
        && c.settlement_covers && c.observed_after_erased && c.record_before_observed
    ),
))]
pub fn receipt_is_valid(c: ReceiptCheck) -> bool {
    c.same_erase && c.replica_matches && c.issuer_first && c.rest_sorted
        && c.log_line_settled && c.has_family_mask && c.not_retired
        && c.settlement_covers && c.observed_after_erased && c.record_before_observed
}

/// Whether a settled receipt covers its committed erase ledger entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_ops_and_times && same_metadata && same_routers && discharged),
))]
pub fn receipt_covers_entry(
    same_ops_and_times: bool, same_metadata: bool, same_routers: bool, discharged: bool,
) -> bool {
    same_ops_and_times && same_metadata && same_routers && discharged
}

/// Whether a record of an unproven erase names the expected erase and at least one missing line.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_issuer && same_position && has_missing),
))]
pub fn unproven_erase_valid(same_issuer: bool, same_position: bool, has_missing: bool) -> bool {
    same_issuer && same_position && has_missing
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ledger_that_does_not_reach_the_erase_never_says_that_it_settled() {
        assert_eq!(through(8, None, &[]), Through::NotEntered);
        assert_eq!(through(8, Some(7), &[Listed { at: 7, owes: None }]), Through::NotEntered);
        assert_eq!(through(8, Some(8), &[]), Through::Settled);
    }

    #[test]
    fn the_earliest_deadline_is_owed_and_nothing_from_the_first_open_erase_on_counts_as_settled() {
        let listed = |owes: [Option<i64>; 3]| [(8, owes[0]), (9, owes[1]), (12, owes[2])].map(|(at, owes)| Listed { at, owes });
        assert_eq!(through(12, Some(12), &listed([None, None, None])), Through::Settled);
        assert_eq!(through(12, Some(20), &listed([Some(200), Some(150), None])), Through::Owed { due: 150, settled: 7 });
        assert_eq!(through(12, Some(12), &listed([None, Some(150), Some(200)])), Through::Owed { due: 150, settled: 8 });
        assert_eq!(through(12, Some(12), &listed([None, None, Some(120)])), Through::Owed { due: 120, settled: 11 });
    }

    #[test]
    fn the_first_debt_bounds_progress_even_when_a_later_erase_is_due_sooner() {
        let last = Listed { at: u64::MAX, owes: Some(i64::MIN) };
        let debt = Listed { at: 4, owes: Some(i64::MAX) };
        assert_eq!(through(u64::MAX, Some(u64::MAX), &[last, debt]), Through::Owed { due: i64::MIN, settled: 3 });
        assert_eq!(through(u64::MAX, Some(u64::MAX), &[last]), Through::Owed { due: i64::MIN, settled: u64::MAX - 1 });
        assert_eq!(settled_prefix(2, 4), 2);
        assert_eq!(settled_prefix(u64::MAX, 0), 0);
    }

    #[test]
    fn coverage_discharges_a_descendant_only_of_an_erase_without_units() {
        let member = |issuer, evidence| Member { issuer, evidence };
        let covered = [member(true, Some(Evidence::Covered)), member(false, Some(Evidence::Covered))];
        assert!(is_discharged(needs_claims(0, 0), &covered));
        assert!(is_discharged(needs_claims(1, 1), &covered));
        assert!(!is_discharged(needs_claims(1, 0), &covered));
        for done in [Evidence::Claimed, Evidence::Disposed] {
            assert!(is_discharged(true, &[member(true, Some(Evidence::Covered)), member(false, Some(done))]));
        }
        assert!(!is_discharged(false, &[member(true, Some(Evidence::Covered)), member(false, None)]));
        assert!(!is_discharged(false, &[]));
    }

    #[test]
    fn each_trace_of_a_puncture_makes_the_log_owe_its_record() {
        assert_eq!(puncture_left(false, 0, false, false), PunctureLeft::Nothing);
        assert_eq!(puncture_left(true, 0, false, false), PunctureLeft::Record);
        for (swept, unfinished) in [(1, false), (0, true)] {
            assert_eq!(puncture_left(false, swept, unfinished, false), PunctureLeft::MarkerAndRecord);
            assert_eq!(puncture_left(true, swept, unfinished, true), PunctureLeft::Nothing);
        }
    }

    #[test]
    fn repairing_a_missing_marker_keeps_the_log_debt_until_the_record_is_carried() {
        for (swept, unfinished) in [(0, true), (u64::MAX, false), (u64::MAX, true)] {
            assert_eq!(puncture_left(false, swept, unfinished, false), PunctureLeft::MarkerAndRecord);
            assert_eq!(puncture_left(true, swept, unfinished, false), PunctureLeft::Record);
            for marked in [false, true] {
                assert_eq!(puncture_left(marked, swept, unfinished, true), PunctureLeft::Nothing);
            }
        }
    }
}
