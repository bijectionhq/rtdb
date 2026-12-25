// What the walk over the waiting rows relies on.
use crate::due_room::*;
use vstd::prelude::*;

verus! {

/// Two rows that a record takes pass its bytes only where the first one does so alone.
pub(crate) fn two_rows_pass_the_bytes_only_by_the_first(limit: usize, first: usize, second: usize) -> (taken: bool)
    ensures taken && second > 0 ==> first + second <= limit,
{
    let mut room = DueRoom::of(limit);
    let one = room.take(first);
    let two = room.take(second);
    one && two
}

/// The record of an erase counts no row that waits.
pub(crate) fn an_erase_counts_no_waiting_row(bytes: usize) -> (taken: bool)
    ensures taken ==> bytes == 0,
{
    DueRoom::none().take(bytes)
}

}
