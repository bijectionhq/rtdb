// What the callers of `predecessor_step` rely on.
use crate::predecessor_step::*;
use vstd::prelude::*;

verus! {

/// Resolving an incumbent or a proposal requires a conclusive answer from the same unit.
pub(crate) fn a_binding_needs_two_negative_readings(ledgers: Result<bool, u8>, marker: Result<Option<bool>, u8>)
    -> (out: Result<BindingUnitStatus, u8>)
    ensures
        out == Ok::<BindingUnitStatus, u8>(BindingUnitStatus::Open) <==>
            (ledgers == Ok::<bool, u8>(false) && (marker matches Ok(told) && told != Some(true))),
        marker matches Err(reason) ==> (ledgers != Ok::<bool, u8>(true) ==> out == Err::<BindingUnitStatus, u8>(reason)),
{
    let answer = closed_unit(ledgers, || -> (read: Result<Option<bool>, u8>) ensures read == marker { marker });
    binding_status(answer)
}

pub(crate) fn an_admitted_probe_has_one_member(descendant: Option<u128>, first: u128, second: u128, writable: bool) {
    let left = probe_allowed(descendant, first, writable);
    let right = probe_allowed(descendant, second, writable);
    assert(left && right ==> writable && first == second && descendant == Some(first));
}

/// A conclusive read has exactly the live unit or a vacant point.
pub(crate) fn only_an_erase_frees_a_point(erased: bool, unit: u64) {
    let status = binding_status::<u8>(Ok(erased));
    let incumbent = binding_evidence(status, Some(unit), None);
    assert((incumbent == Ok::<Option<u64>, u8>(None)) <==> erased);
    assert((incumbent == Ok::<Option<u64>, u8>(Some(unit))) <==> !erased);
}

pub(crate) fn a_closed_incumbent_is_vacant_but_a_closed_proposal_is_refused(unit: u64) {
    let incumbent = binding_evidence(binding_status::<u8>(Ok(true)), Some(unit), None);
    let proposal = binding_evidence(binding_status::<u8>(Ok(true)), false, true);
    assert(incumbent == Ok::<Option<u64>, u8>(None) && proposal == Ok::<bool, u8>(true));
}

pub(crate) fn every_probe_is_answered_or_read(defined: bool, asked: usize) {
    match missing_probes(defined, asked) {
        Some(count) => assert(!defined && count == asked),
        None => assert(defined),
    }
}

pub(crate) fn a_live_probe_has_one_ceiling(birth: u64, issued: u64, ceiling: u64, mark: u64) {
    let marked = live_probe(birth, issued, ceiling, Some(mark));
    let unmarked = live_probe(birth, issued, ceiling, None);
    assert(unmarked == (birth < issued && issued <= ceiling));
    assert(marked == (unmarked && mark <= ceiling));
}

/// The seek and the filter over what it read find exactly the rows that ended in the window.
pub(crate) fn a_row_that_ends_in_the_window_is_read(expires: i64, after: i64, through: Option<i64>) -> (found: bool)
    ensures found == ends_in_spec(expires, after, through),
{
    match sought_ends(after, through) {
        None => false,
        Some((from, to)) => {
            let read = from <= expires && match to { Some(end) => expires < end, None => true };
            read && ends_in(expires, after, through)
        }
    }
}

/// A guard never passes over an edit after its basis, whether or not the edit states its position.
pub(crate) fn a_later_edit_is_told_or_refused(at: Option<u64>, actual: Ghost<u64>, time: i64, since: u64, clock: i64, latest: u64) -> (out: EditAt)
    requires
        at matches Some(known) ==> known == actual@,
        in_order(actual@, time, since, clock),
        since < actual@,
    ensures
        !(out is Before),
        out matches EditAt::Told(told) ==> told == actual@,
{
    edit_at(at, time, since, clock, latest)
}

/// A marker closes its unit also where the ledgers cannot answer, and an unanswered question is never taken for an open unit.
pub(crate) fn a_marked_unit_is_closed_whatever_the_ledgers_answer(unanswered: u8) -> (out: (Result<bool, u8>, Result<bool, u8>))
    ensures out.0 == Ok::<bool, u8>(true), out.1 is Err,
{
    (is_closed(Err(unanswered), true), is_closed(Err(unanswered), false))
}

/// A hold that has named a version takes no second copy of it.
pub(crate) fn a_version_that_was_named_is_not_copied_again(own: Option<bool>, absent: bool) -> (out: Copied)
    requires own != Some(false),
    ensures out is Held,
{
    copied(own, Some(true), absent)
}

/// A write takes a unit for open only where the ledgers said that they do not have it and the marker row was read without a marker.
pub(crate) fn an_open_unit_was_asked_of_both(ledgers: Result<bool, u8>, marker: Result<Option<bool>, u8>) -> (open: bool)
    ensures open ==> ledgers == Ok::<bool, u8>(false) && (marker matches Ok(told) && told != Some(true)),
{
    let out = closed_unit(ledgers, || -> (read: Result<Option<bool>, u8>) ensures read == marker { marker });
    match out {
        Ok(closed) => !closed,
        Err(_) => false,
    }
}

/// A row that its label hides is found by the seek of its table, so the judge can refuse the guard for it.
pub(crate) fn a_governed_guard_seeks_every_row_of_its_places(unit: Option<Vec<u8>>, ends: Option<(Option<i64>, i64)>, every_place: bool)
    -> (out: GuardSeek)
    ensures out is Places,
{
    seek_of(true, unit, ends, every_place)
}

}
