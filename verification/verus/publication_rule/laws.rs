//! What the answer to a publication promises to the readers of its table.

#[cfg(verus_keep_ghost)]
use crate::publish_rule::{admitted_of, clean};
use crate::forget_rule::{ended_lives, forgotten_through};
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

/// LAW: a start finds the lifetimes that it asks for. It reads the log from above the version that its root covers, and a
/// file that a record there took at `again` keeps its lifetime, so the start knows the record that the root's pages hold.
pub fn a_start_finds_the_lifetimes_it_asks_for(removed: &[Option<Version>], covered: Version, most: usize, file: Ghost<int>, again: Ghost<Version>) -> (out: Vec<usize>)
    requires 0 <= file@ < removed@.len(), removed@[file@] == Some(again@), again@.0 > covered.0,
    ensures forall|k: int| 0 <= k < out@.len() ==> #[trigger] out@[k] != file@,
{
    ended_lives(removed, covered, most)
}

/// LAW: a merge that drops versions, planned while a file was live that the catalog forgot since, is not taken. The catalog
/// could not say that the merge left the file out.
pub fn a_merge_older_than_a_forgotten_file_is_refused(
    table: &Table, before: Version, taken: &[Version], plan: &Plan, claim: &Claim<u64>, inputs: &[Named<u64>], outputs: &[Named<u64>], gone: Ghost<int>,
) -> (out: Verdict<u64>)
    requires claim.complete, 0 <= gone@ < taken@.len(), taken@[gone@].0 > plan.base.0,
    ensures !(out is Applied),
{
    let forgotten = forgotten_through(before, taken);
    let after = Table { retired: table.retired, flushed: table.flushed, last_erase: table.last_erase, floor: table.floor, forgotten };
    judge_files(&after, plan, claim, inputs, outputs)
}

/// LAW: a publication that comes again is not applied again, though its inputs were forgotten. They are not live.
pub fn a_forgotten_publication_is_not_applied_again(table: &Table, plan: &Plan, claim: &Claim<u64>, inputs: &[Named<u64>], outputs: &[Named<u64>], gone: Ghost<int>) -> (out: Verdict<u64>)
    requires 0 <= gone@ < inputs@.len(), !inputs@[gone@].live,
    ensures !(out is Applied),
{
    judge_files(table, plan, claim, inputs, outputs)
}

} // verus!
