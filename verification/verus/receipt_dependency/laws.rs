//! Which receipts an erase closes, and how far an attachment grows.

use crate::dependency_step::{Dependency, closes, lists_rows, lists_tables};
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
    let of_tables = if !lists_tables(any, tables, bound) { 1 } else if tables == 0 { 0 } else { tables + 1 };
    assert(of_rows + of_tables <= 2 * bound + 1);
}

}
