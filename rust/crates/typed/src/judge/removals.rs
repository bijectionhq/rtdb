//! What the writes of a batch take from the rows that stood before it: their deadlines, and the counts of expired rows.
//!
//! A deadline is told once, at the first write of the batch that ends it. [`names`] says of each write which deadlines it can
//! end, and [`is_told`] which of them were not told before. A write that takes the whole row or its table silences the row for the
//! rest of the batch.

#![allow(unexpected_cfgs)]

#[path = "removals_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removals_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a write does to the rows that it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Takes {
    /// The row is gone at the commit.
    Row,
    /// Every row of the table is gone.
    Table,
    /// The row stays, and what it held before is no longer evidence.
    Evidence,
}

/// What stands before a write: whether an earlier write of the batch took the table, or the row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Gone {
    pub table: bool,
    pub row: bool,
}

/// The deadlines that the judge looks up for a write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Names {
    Nothing,
    /// Every deadline that is armed on the row.
    Row,
    /// Every deadline that is armed on a row of the table.
    Table,
    /// The deadlines of the row that had ended before the batch, or that end with what is erased.
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the batch did before to one deadline and to its row.
pub(super) struct Told {
    pub gone: Gone,
    pub ended: bool,
}

/// One write, for a deadline of the row or the table that it names. `ends` says that the deadline is in the answer to
/// [`Names::Ended`].
pub(super) struct Step {
    pub takes: Takes,
    pub ends: bool,
}

pub(super) open spec fn asked(takes: Takes, gone: Gone) -> Names {
    if gone.table {
        Names::Nothing
    } else if takes is Table {
        Names::Table
    } else if gone.row {
        Names::Nothing
    } else if takes is Row {
        Names::Row
    } else {
        Names::Ended
    }
}

pub(super) open spec fn tells(told: Told, step: Step) -> bool {
    match asked(step.takes, told.gone) {
        Names::Nothing => false,
        Names::Ended => step.ends && !told.ended,
        _ => !told.gone.row && !told.ended,
    }
}

pub(super) open spec fn then(told: Told, step: Step) -> Told {
    Told {
        gone: Gone { table: told.gone.table || step.takes is Table, row: told.gone.row || step.takes is Row },
        ended: told.ended || (asked(step.takes, told.gone) is Ended && step.ends),
    }
}

pub(super) open spec fn before(steps: Seq<Step>, n: int) -> Told
    decreases n,
{
    if n <= 0 {
        Told { gone: Gone { table: false, row: false }, ended: false }
    } else {
        then(before(steps, n - 1), steps[n - 1])
    }
}

/// The write ends the deadline, whether or not it was told.
pub(super) open spec fn ends_it(step: Step) -> bool { !(step.takes is Evidence) || step.ends }

pub(super) open spec fn silent(told: Told) -> bool { told.gone.table || told.gone.row || told.ended }

proof fn silence_is_an_end(steps: Seq<Step>, n: int)
    requires 0 <= n <= steps.len(),
    ensures silent(before(steps, n)) <==> exists|i: int| 0 <= i < n && ends_it(#[trigger] steps[i]),
    decreases n,
{
    if n > 0 {
        silence_is_an_end(steps, n - 1);
        if ends_it(steps[n - 1]) {
            assert(silent(before(steps, n)));
        } else if silent(before(steps, n)) {
            let i = choose|i: int| 0 <= i < n - 1 && ends_it(#[trigger] steps[i]);
            assert(ends_it(steps[i]));
        }
    }
}

/// A deadline is told at the first write that ends it, and at no other.
pub(super) proof fn a_deadline_is_told_at_its_first_end(steps: Seq<Step>, n: int)
    requires 0 <= n < steps.len(),
    ensures tells(before(steps, n), steps[n])
        <==> ends_it(steps[n]) && forall|i: int| 0 <= i < n ==> !ends_it(#[trigger] steps[i]),
{
    silence_is_an_end(steps, n);
}

}

/// Which deadlines the judge looks up for a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asked(takes, gone)))]
pub(super) fn names(takes: Takes, gone: Gone) -> Names {
    match takes {
        Takes::Table => if gone.table { Names::Nothing } else { Names::Table },
        Takes::Row => removals_step::row_lookup(gone.table, gone.row, Names::Row, Names::Nothing),
        Takes::Evidence => if gone.table || gone.row { Names::Nothing } else { Names::Ended },
    }
}

/// Whether a deadline that was found for `names` is told now. `row_gone` and `ended` say what the batch did to it before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!(names is Nothing) && !row_gone && !ended),
        forall|told: Told, step: Step|
            told.gone.row == row_gone && told.ended == ended && #[trigger] asked(step.takes, told.gone) == names
                && (names is Ended ==> step.ends) ==> out == #[trigger] tells(told, step),
))]
pub(super) fn is_told(names: Names, row_gone: bool, ended: bool) -> bool {
    match names {
        Names::Nothing => false,
        Names::Row | Names::Table | Names::Ended => !row_gone && !ended,
    }
}

/// When the row expired, where it did by `now`. A row that is live or never expires has no count to fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(deadline) => expires == Some(deadline) && deadline <= now,
    None => expires matches Some(end) ==> now < end,
}))]
pub(super) fn expired_at(expires: Option<i64>, now: i64) -> Option<i64> {
    match expires {
        Some(end) => if end <= now { Some(end) } else { None },
        None => None,
    }
}

/// Whether every entry of a sweep is due at the time of its commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < deadlines@.len() ==> #[trigger] deadlines@[i] <= now),
))]
pub(super) fn all_due(deadlines: &[i64], now: i64) -> bool {
    if let Some(answer) = removals_step::short_sweep(deadlines, now) { return answer; }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= deadlines@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] deadlines@[i] <= now,
        decreases deadlines@.len() - next,
    ))]
    while removals_step::pending(next, deadlines.len()) {
        if deadlines[next] > now { return false; }
        next = removals_step::advance(next, deadlines.len());
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_deadline_is_told_once_whatever_follows() {
        let open = Gone { table: false, row: false };
        assert_eq!([Takes::Row, Takes::Table, Takes::Evidence].map(|takes| names(takes, open)), [Names::Row, Names::Table, Names::Ended]);
        let row = Gone { row: true, ..open };
        assert_eq!([Takes::Row, Takes::Table, Takes::Evidence].map(|takes| names(takes, row)), [Names::Nothing, Names::Table, Names::Nothing]);
        assert!([Takes::Row, Takes::Table, Takes::Evidence].iter().all(|takes| names(*takes, Gone { table: true, row: false }) == Names::Nothing));
        assert!(is_told(Names::Table, false, false) && !is_told(Names::Table, true, false) && !is_told(Names::Row, false, true));
    }

    /// Unrun.
    #[test]
    fn an_expiry_is_due_from_its_instant_on() {
        assert_eq!((expired_at(Some(5), 5), expired_at(Some(6), 5), expired_at(None, 5)), (Some(5), None, None));
        assert!(all_due(&[5], 5) && !all_due(&[6], 5));
        assert!(all_due(&[4, 5], 5) && all_due(&[], 5) && !all_due(&[5, 6], 5));
    }
}
