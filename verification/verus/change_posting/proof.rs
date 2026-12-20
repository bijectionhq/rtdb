#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
pub mod index_key;

extern crate self as rtdb_value;

#[path = "../../../rust/crates/typed/src/seek/posting.rs"]
mod posting;

use posting::{Entry, published_spec, row_entries};
use vstd::prelude::*;

verus! {

spec fn change_slot(start: nat, has_place: bool) -> int {
    if has_place { start as int + 1 } else { start as int }
}

/// Compose the production constructor and lowering contracts for any existing batch prefix,
/// any unit and expiry entries, and any fallible operation constructor.
fn published_change_reaches_batch<Table, Op, Error>(
    changes: Table, place: &[u8], position: u64, id: &[u8], storage_key: &[u8],
    put_place: Option<Entry<Table>>, additional: Vec<Entry<Table>>, ops: &mut Vec<Op>,
    put: &impl Fn(Table, Vec<u8>, Vec<u8>, Vec<u8>) -> Result<Op, Error>,
    erase: &impl Fn(Table, Vec<u8>, Vec<u8>) -> Op,
    end: &impl Fn(Table, Vec<u8>, Vec<u8>) -> Op,
) -> (out: Result<(), Error>)
    requires
        forall|table, key, row, place| #[trigger] put.requires((table, key, row, place)),
        forall|table, key, place| #[trigger] erase.requires((table, key, place)),
        forall|table, key, place| #[trigger] end.requires((table, key, place)),
    ensures
        out is Ok ==> final(ops)@.take(old(ops)@.len() as int) == old(ops)@,
        out is Ok ==> final(ops)@.len() == old(ops)@.len() + additional@.len()
            + if put_place.is_some() { 2nat } else { 1nat },
        out is Ok ==> exists|key: Vec<u8>, row: Vec<u8>, at_place: Vec<u8>|
            #[trigger] put.ensures((changes, key, row, at_place),
                Ok(final(ops)@[change_slot(old(ops)@.len(), put_place.is_some())])) &&
            published_spec(changes, place@, position, id@, storage_key@, changes, key@, row@, at_place@),
{
    let lower = |entry: Entry<Table>| -> (out: Result<Op, Error>)
        ensures match entry {
            Entry::Put { index, key, row, place } => put.ensures((index, key, row, place), out),
            _ => true,
        },
    {
        entry.lower(put, erase, end)
    };
    let entries = row_entries(changes, place, position, id, storage_key, put_place, additional);
    let ghost index = if put_place.is_some() { 1int } else { 0int };
    let result = entries.try_lower(ops, lower);
    if result.is_ok() {
        let ghost at = change_slot(old(ops)@.len(), put_place.is_some());
        assert(at == old(ops)@.len() + index);
        assert(lower.ensures((entries@[index],), Ok(ops@[old(ops)@.len() + index])));
    }
    result
}

}

fn main() {}
