// What a trim keeps (Lean `RTDB.Writer.RetainedRelease`).
use crate::rows_below::{removed, resident, rows_below};
use vstd::prelude::*;

verus! {

/// The record at `at` leaves exactly when it lies below the new floor.
proof fn a_trim_removes_exactly_the_records_below(floor: u64, base: u64, rows: nat, at: int)
    requires floor <= at < floor + rows,
    ensures (at - floor < removed(floor, base, rows)) == (at < base),
{
}

/// Two trims in order remove what the second alone would.
proof fn trims_compose(floor: u64, first: u64, second: u64, rows: nat)
    requires floor <= first <= second, first <= floor + rows,
    ensures removed(floor, first, rows) + removed(first, second, (rows - removed(floor, first, rows)) as nat)
        == removed(floor, second, rows),
{
}

/// A floor that does not rise removes nothing.
pub fn a_floor_that_stays_removes_nothing(floor: u64, rows: usize) {
    let gone = rows_below(floor, floor, rows);
    assert(gone == 0);
}

/// Draining the prefix preserves both slice boundaries relative to the original records.
fn retained_entries_after_trim(floor: u64, base: u64, rows: usize, first: u64, last: u64)
    requires floor <= base,
{
    let before = resident(floor, first, last, rows);
    let gone = rows_below(floor, base, rows);
    let after = resident(base, first, last, rows - gone);
    assert((after is Some) == ((before is Some) && base <= first && base <= last));
    if let (Some(old_range), Some(new_range)) = (before, after) {
        assert(old_range.0 == gone + new_range.0);
        assert(old_range.1 == gone + new_range.1);
    }
}

}
