//! What the answer to a publication promises to the readers of its table.

#[cfg(verus_keep_ghost)]
use crate::publish_rule::{admitted_of, clean};
use crate::publish_rule::{Claim, Extended, Named, Plan, Table, Verdict, first_version, judge_derived, judge_files, judge_successor};
use rtdb_value::coord::Version;
use vstd::prelude::*;

verus! {

/// LAW: no record reads a file twice, or the rows of the file would stand twice in its outputs.
pub fn a_file_is_read_once(table: &Table, plan: &Plan, claim: &Claim<u64>, inputs: &[Named<u64>], outputs: &[Named<u64>], twice: Ghost<int>) -> (out: Verdict<u64>)
    requires 0 <= twice@ < inputs@.len(), inputs@[twice@].again,
    ensures !(out is Applied),
{
    judge_files(table, plan, claim, inputs, outputs)
}

/// LAW: a flush takes up where the flushed rows end, so no row is left out between them.
pub fn no_row_is_left_between_flushes(table: &Table, plan: &Plan, claim: &Claim<u64>, inputs: &[Named<u64>], outputs: &[Named<u64>]) -> (out: Verdict<u64>)
    requires claim.tail is Some, (claim.tail->0).0.0 != table.flushed.0,
    ensures !(out is Applied),
{
    judge_files(table, plan, claim, inputs, outputs)
}

/// LAW: a file that may hold rows that the latest erase took is not copied unless the record masked them.
pub fn no_erased_row_is_copied(table: &Table, plan: &Plan, claim: &Claim<u64>, inputs: &[Named<u64>], outputs: &[Named<u64>], old: Ghost<int>) -> (out: Verdict<u64>)
    requires 0 <= old@ < inputs@.len(), !clean(*table, *plan, admitted_of(inputs@[old@])),
    ensures !(out is Applied),
{
    judge_files(table, plan, claim, inputs, outputs)
}

/// LAW: a derived file takes no name that the catalog knows.
pub fn a_derived_file_has_a_name_of_its_own(table: &Table, plan: &Plan, tries: &[Extended<u64>], drops: bool, known: u64) -> (out: Verdict<u64>)
    ensures !(out is Applied),
{
    judge_derived(table, plan, tries, drops, Some(known))
}

/// LAW: no sections are added to a cold manifest that still owes the latest erase.
pub fn sections_wait_for_the_erase(table: &Table, plan: &Plan, frontier: Version, settled: Version) -> (out: Verdict<u64>)
    requires table.last_erase is Some, settled.0 < (table.last_erase->0).0,
    ensures !(out is Applied),
{
    judge_successor(table, plan, frontier, settled, None)
}

/// LAW: a row at `row` that an input holds, and that the record does not leave out, does not lie below the first version
/// that the outputs tell. A reader passes over a file by that version.
pub fn a_kept_row_is_not_passed_over(firsts: &[Version], tail: Option<Version>, at: Version, dropped: Option<Version>, row: Ghost<u64>, holder: Ghost<int>) -> (out: Version)
    requires
        0 <= holder@ < firsts@.len(), firsts@[holder@].0 <= row@,
        dropped is Some ==> (dropped->0).0 <= row@,
    ensures out.0 <= row@,
{
    first_version(firsts, tail, at, dropped)
}

} // verus!
