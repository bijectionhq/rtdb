//! What an owner of keys gets from a table of their places.

use crate::slot_table::SlotTable;
use vstd::prelude::*;

verus! {

/// A search for a stored place ends at it.
fn a_stored_place_is_found(table: &SlotTable, hash: u32, place: u32) -> (found: Option<u32>)
    requires table.sound(), table.holds(hash, place),
    ensures found == Some(place),
{
    match table.find(hash, |other: u32| -> (out: bool) ensures out == (other == place) { other == place }) {
        Ok(found) => Some(found),
        Err(_) => {
            assert(table.holds(hash, place));
            None
        }
    }
}

/// A place is found after its table took it and grew.
fn growth_forgets_nothing(table: SlotTable, hash: u32, place: u32) -> (found: Option<Option<u32>>)
    requires
        table.sound(), place != u32::MAX, !table.holds(hash, place), table.pairs() + 1 < table.size(),
    ensures found matches Some(found) ==> found == Some(place),
{
    let mut table = table;
    match table.find(hash, |other: u32| -> (out: bool) ensures out == (other == place) { other == place }) {
        Ok(_) => None,
        Err(vacancy) => {
            table.store(vacancy, place);
            match table.doubled() {
                Some(wide) => Some(a_stored_place_is_found(&wide, hash, place)),
                None => None,
            }
        }
    }
}

}
