//! What an owner of keys gets from a table of its cells.

use crate::cell::{KeyCell, cell_hash};
use crate::slot_table::{size_for, SlotTable};
use vstd::prelude::*;

verus! {

/// A table sized for the complete batch needs no growth at any prefix, including the last insertion.
fn a_sized_batch_stays_below_growth(
    table: &SlotTable<u64>, of: Ghost<spec_fn(u64) -> u32>, expected: u32,
)
    requires table.sound(of@), table.pairs() <= expected,
{
    let slots = table.slots();
    if let Some(size) = size_for(expected) {
        if slots == size {
            assert(exists|hash: spec_fn(u64) -> u32| table.sound(hash)) by {
                assert(table.sound(of@));
            }
            let grow = table.crowded();
            assert(!grow && table.pairs() + 1 < slots);
        }
    }
}

/// Grouping compares bytes by content even when the two pages have different storage.
proof fn equal_cells_share_a_hash(left: KeyCell<'_>, right: KeyCell<'_>)
    requires
        match (left, right) {
            (KeyCell::Null, KeyCell::Null) => true,
            (KeyCell::I64(a), KeyCell::I64(b)) => a == b,
            (KeyCell::Bool(a), KeyCell::Bool(b)) => a == b,
            (KeyCell::Bytes(a), KeyCell::Bytes(b)) => a@ == b@,
            _ => false,
        },
    ensures cell_hash(left) == cell_hash(right),
{
}

/// A search for a stored cell ends at it, though the walk may meet cells of other hashes.
fn a_stored_cell_is_found(table: &SlotTable<u64>, of: Ghost<spec_fn(u64) -> u32>, hash: u32, cell: u64) -> (found: Option<u64>)
    requires table.sound(of@), table.holds(cell), of@(cell) == hash,
    ensures found == Some(cell),
{
    let same = |other: u64| -> (out: bool) ensures out == (other == cell) { other == cell };
    let answer = table.find(hash, same);
    match answer {
        Ok(found) => Some(found),
        Err(_) => {
            assert(table.holds(cell));
            None
        }
    }
}

/// A cell is found after its table took it and grew.
fn growth_forgets_nothing(
    table: SlotTable<u64>, of: Ghost<spec_fn(u64) -> u32>, hash_of: impl Fn(u64) -> u32, hash: u32, cell: u64,
) -> (found: Option<Option<u64>>)
    requires
        table.sound(of@), !table.holds(cell), of@(cell) == hash, table.pairs() + 1 < table.size(),
        forall|cell: u64| #[trigger] call_requires(hash_of, (cell,)),
        forall|cell: u64, hash: u32| #[trigger] call_ensures(hash_of, (cell,), hash) ==> hash == of@(cell),
    ensures found matches Some(found) ==> found == Some(cell),
{
    let mut table = table;
    let same = |other: u64| -> (out: bool) ensures out == (other == cell) { other == cell };
    let answer = table.find(hash, same);
    match answer {
        Ok(_) => None,
        Err(vacancy) => {
            let _ = #[verus_spec(with of)]
                table.store(vacancy, cell);
            let wide = table.doubled(hash_of);
            match wide {
                Some(wide) => Some(a_stored_cell_is_found(&wide, of, hash, cell)),
                None => None,
            }
        }
    }
}

}
