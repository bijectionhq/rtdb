// What a retraction by timestamp and a read past retracted rows rely on.

use crate::{retracted_rows::{is_named, live_rows, named_rows, next_live, taken}, time_rows::ascending};
use vstd::prelude::*;

verus! {

/// Every row at a named timestamp is retracted, also where several rows share it.
fn no_named_row_stays(held: &[i64], named: &[i64], name: usize, Ghost(row): Ghost<int>)
    requires
        ascending(held@), ascending(named@),
        name < named@.len(), 0 <= row < held@.len(), held@[row] == named@[name as int],
{
    let runs = named_rows(held, named);
    assert(is_named(named@, held@[row]));
    assert(taken(runs@, row));
}

/// A row whose timestamp nobody named stays.
fn no_other_row_goes(held: &[i64], named: &[i64], Ghost(row): Ghost<int>)
    requires ascending(held@), ascending(named@), 0 <= row < held@.len(), !is_named(named@, held@[row]),
{
    let runs = named_rows(held, named);
    assert(!taken(runs@, row));
}

/// A read gives no row that the mask holds, and leaves out no other.
fn a_read_gives_the_rows_outside_the_mask(mask: &[bool], row: usize)
    requires row < mask@.len(),
{
    let gone = |at: usize| -> (out: bool)
        requires at < mask@.len(),
        ensures out == mask@[at as int],
    { mask[at] };
    let live = live_rows(0, mask.len(), gone);
    assert(call_ensures(gone, (row,), !live@.contains(row)));
    assert(live@.contains(row) == !mask@[row as int]);
}

/// A scan that steps to the next live row passes over no live row.
fn a_step_passes_over_no_live_row(mask: &[bool], from: usize, row: usize)
    requires from <= row < mask@.len(), !mask@[row as int],
{
    let gone = |at: usize| -> (out: bool)
        requires at < mask@.len(),
        ensures out == mask@[at as int],
    { mask[at] };
    let live = next_live(from, mask.len(), gone);
    if row < live { assert(call_ensures(gone, (row,), true)); }
    assert(live <= row);
    assert(live < mask@.len());
    assert(!mask@[live as int]);
}

}
