// What a reader that expects versions, and the fold of a commit, rely on.

use crate::expected::{ObservedVersions, VersionChange, VersionExpectation, aligned as observations_align, entry_moved};
use crate::frame_step::{TimeProblem, cut_time, exact_frame, write_cut_time};
use crate::id::TableRef;
use crate::identity_order::one_table;
use crate::mask::VersionMask;
use crate::mismatch_step::{ChangeProblem, InputProblem, changed, read_inputs, same_claim, write_mismatch};
use vstd::prelude::*;

verus! {

/// M59. Genesis is canonically undated. Every later position retains its exact signed time.
fn cut_time_round_trip(position: u64, time: i64) {
    let encoded = write_cut_time(position, time);
    let decoded = cut_time(position, encoded);
    match decoded {
        Ok(actual) => assert(actual == if position == 0 { 0i64 } else { time }),
        Err(TimeProblem::DatedGenesis) => assert(false),
        Err(TimeProblem::UndatedCommit) => assert(false),
    }
}

fn accepted_cut_time_reencodes(position: u64, wire: Option<i64>) {
    if let Ok(time) = cut_time(position, wire) {
        let encoded = write_cut_time(position, time);
        assert(encoded == wire);
    }
}

/// M59. Neither direction can consume a prefix of either list and discard the rest.
fn observation_frame_round_trip<'a, E, O>(entries: &'a [E], seen: &'a [O])
    -> (out: Option<(&'a [E], &'a [O])>)
    ensures
        out is None <==> entries@.len() != seen@.len(),
        out matches Some(pair) ==> pair.0@ == entries@ && pair.1@ == seen@,
{
    match exact_frame(entries, seen) {
        None => None,
        Some((keys, values)) => exact_frame(keys, values),
    }
}

/// An emitted claim carries at least one real difference even when its only difference is a table.
fn emitted_change_is_nonempty(change: Option<VersionChange>, claim: &VersionChange) -> (out: bool)
    ensures
        out ==> claim.catalog || claim.erasure || claim.tables@.len() > 0,
        out ==> change is Some,
{
    match changed(change) {
        Ok(decoded) => same_claim(&decoded, claim),
        Err(_) => false,
    }
}

/// M59. Both evidence fields survive. The optional cut and explicit truncation bit are independent.
fn mismatch_fields_round_trip<E, O, C>(
    expected: E, observed: O, cut: Option<C>, truncated: bool,
) -> (out: (Result<(E, O), InputProblem>, Option<C>, Option<bool>))
    ensures out == (Ok((expected, observed)), cut, Some(truncated)),
{
    let fields = write_mismatch(expected, observed, cut, truncated);
    (read_inputs(fields.0, fields.1), fields.2, fields.3)
}

/// A changed table in a complete observation remains named by the admitted refusal.
fn moved_table_survives_refusal(expected: &VersionExpectation, observed: &ObservedVersions, at: Ghost<int>)
    -> (out: Result<VersionChange, ChangeProblem>)
    requires
        expected.entries().len() <= 256,
        observations_align(*expected, *observed),
        0 <= at@ < expected.entries().len(),
        entry_moved(expected.entries(), observed.tables@, at@),
    ensures
        out is Ok,
        out matches Ok(change) ==> change.tables@.contains(at@ as u32),
{
    let changes = expected.changes(observed);
    proof {
        assert(changes is Some);
        let change = changes.unwrap();
        assert(change.tables@.contains(at@ as u32));
        assert(change.tables@.len() > 0);
    }
    changed(changes)
}

// LAW: a refused expectation names each table that moved.
pub fn a_moved_entry_is_named(expected: &VersionExpectation, observed: &ObservedVersions, at: Ghost<int>)
    requires
        expected.entries().len() <= 256, 0 <= at@ < expected.entries().len(),
        expected.entries().len() == observed.tables@.len(),
        entry_moved(expected.entries(), observed.tables@, at@),
{
    let change = expected.changes(observed);
    if let Some(change) = change {
        assert(change.tables@.contains(at@ as u32));
        assert(change.tables@.len() > 0);
        let empty = change.is_empty();
        assert(!empty);
    }
}

// LAW: a mask that a second table is added to advances both, and no third.
pub fn both_tables_are_advanced(first: TableRef, second: &TableRef) -> (out: VersionMask)
    ensures forall|other: TableRef| #[trigger] out.advances(other) == (one_table(first, other) || one_table(*second, other)),
{
    let mut out = VersionMask::table(first);
    out.add(second);
    out
}

// LAW: the mask of one table is not empty.
pub fn a_table_is_something(table: TableRef) -> (out: bool)
    ensures !out,
{
    let ghost named = table;
    let mask = VersionMask::table(table);
    proof { assert(mask.advances(named)); }
    mask.is_empty()
}

}
