//! Which receipts an erase closes, and how far an attachment grows.

use crate::dependency_step::{Coverage, Dependency, classify, closes, coverage, lists_rows};
use vstd::prelude::*;

verus! {

/// RECEIPT-DEP-1: a receipt that an erase closes under a named row is closed as well where its rows had widened to the lineage.
fn a_receipt_that_widened_is_closed_too(version: u64, row: Option<u64>, last: Option<u64>, owes: bool)
    requires row matches Some(row) ==> (last matches Some(last) && row <= last),
{
    if closes(Dependency::Named, false, version, row, owes) {
        let widened = closes(Dependency::Any, false, version, last, owes);
        assert(widened);
    }
}

/// RECEIPT-DEP-2: without an erase after it and without one that waits for a resolution, a receipt keeps its answer.
fn a_later_receipt_keeps_its_answer(version: u64, last: Option<u64>)
    requires last matches Some(last) ==> last <= version,
{
    let any = closes(Dependency::Any, false, version, last, false);
    let unresolved = closes(Dependency::Unresolved, false, version, None, false);
    let named = closes(Dependency::Named, false, version, last, false);
    assert(!any && !unresolved && !named);
}

/// RECEIPT-DEP-3: beside its units an attachment holds at most `bound` rows, `bound` tables and one entry more.
fn an_attachment_is_bounded(rows: usize, tables: usize, any: bool, bound: usize)
    requires bound < 0x1000_0000,
{
    let of_rows = if lists_rows(rows, bound) { rows } else { 0 };
    let of_tables = match coverage(any, tables, bound) {
        Coverage::RowsOnly => 0,
        Coverage::Lineage => 1,
        Coverage::TablesAndUnresolved => tables + 1,
    };
    assert(of_rows + of_tables <= 2 * bound + 1);
}

/// RECEIPT-DEP-4: every aggregate includes a marker that closes the receipt while an inherited erase is unresolved.
fn an_unresolved_erase_closes_every_aggregate(
    any: bool, tables: usize, bound: usize, version: u64,
    withheld: &[u8; 32], unresolved: &[u8; 32], lineage: &[u8; 32],
)
    requires any || tables > 0,
{
    let closed = match coverage(any, tables, bound) {
        Coverage::RowsOnly => false,
        Coverage::TablesAndUnresolved => {
            let entry = classify(unresolved, withheld, unresolved, lineage);
            closes(entry, false, version, None, true)
        },
        Coverage::Lineage => {
            let entry = classify(lineage, withheld, unresolved, lineage);
            closes(entry, false, version, None, true)
        },
    };
    assert(closed);
}

}
