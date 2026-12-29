// One decision's keying of a placed row (Lean `RTDB.Writer.PlacedDelete` and `PlacedMove`).
use crate::keyed_row::{note, PlacedRow, PlacedWrite};
use vstd::prelude::*;

verus! {

/// A put at a second place moves the row only where the last write deleted it, and leaves the place it moved from.
pub(crate) fn a_delete_then_a_put_moves_the_row(old: u64, new: u64)
    requires old != new,
{
    let deleted = note(None, false, old, PlacedWrite::Delete);
    let moved = note(deleted, false, new, PlacedWrite::Put);
    assert(moved matches Some(row) && row.iid == new && !row.deleted && row.vacated == Some(old));
}

/// A put at a second place is refused while the row still lies at the first.
pub(crate) fn a_put_at_a_second_place_without_a_delete_is_refused(old: u64, new: u64)
    requires old != new,
{
    let put = note(None, false, old, PlacedWrite::Put);
    let second = note(put, false, new, PlacedWrite::Put);
    assert(second is None);
}

/// A row that moved once moves no more, and a put at its current place keeps the original vacancy.
pub(crate) fn a_second_move_is_refused(held: &PlacedRow<u64>, new: u64)
    requires held.vacated is Some, held.iid != new,
{
    let again = note(Some(*held), false, new, PlacedWrite::Put);
    assert(again is None);
    let revived = note(Some(*held), true, held.iid, PlacedWrite::Put);
    assert(revived matches Some(row) && row.iid == held.iid && !row.deleted && row.vacated == held.vacated);
}

}
