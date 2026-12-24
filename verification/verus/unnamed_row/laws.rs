use crate::unnamed_step::{self, missed, CarryingRow};
use vstd::prelude::*;

verus! {

/// UNNAMED-1: a row that stands in the issuer's history, carries a closed unit and has no name in the ledger is found, wherever
/// it lies.
fn a_row_that_the_index_missed_is_found(rows: &[CarryingRow], Ghost(at): Ghost<int>)
    requires 0 <= at < rows@.len(), rows@[at].version <= rows@[at].shared_through, !rows@[at].named,
{
    proof { assert(missed(rows@[at])); }
    let found = unnamed_step::any_missed(rows);
    assert(found);
}

/// UNNAMED-2: rows that the ledger names, and rows that another line wrote after the fork, hold up no erase.
fn a_named_or_foreign_row_is_no_miss(rows: &[CarryingRow])
    requires forall|i: int| 0 <= i < rows@.len() ==>
        (#[trigger] rows@[i]).named || rows@[i].version > rows@[i].shared_through,
{
    let found = unnamed_step::any_missed(rows);
    assert(!found);
}

/// UNNAMED-3: every file that the index serves and that may hold a row of a closed unit is read, unless it is searched by unit
/// already.
fn every_file_that_may_carry_the_unit_is_read(attached: bool) {
    let read = unnamed_step::is_read(true, attached, true);
    assert(read || attached);
}

/// UNNAMED-4: every root that shows the erase is asked, the first one too.
fn the_first_root_past_the_erase_is_asked(covers: u64, erased_at: u64)
    requires covers >= erased_at,
{
    let asked = unnamed_step::is_asked(covers, erased_at);
    assert(asked);
}

/// UNNAMED-5: of an erase whose rows several entries name, the first answers for none, and the last, which closes the same
/// units, for all.
fn the_last_entry_answers_for_the_rows(units: usize)
    requires units > 0,
{
    let (first, last) = (unnamed_step::answers_for_rows(units, true), unnamed_step::answers_for_rows(units, false));
    assert(!first && last);
}

}
