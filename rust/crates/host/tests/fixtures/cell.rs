//! The writer keys and the empty registers of one cell.

use logkeeper_contract::KeyDigest;
use rtdb_cell::maintenance::due_store::DueStore;

pub fn key(n: u8) -> KeyDigest {
    [n; 32]
}

pub fn registers() -> DueStore {
    DueStore::in_memory()
}
