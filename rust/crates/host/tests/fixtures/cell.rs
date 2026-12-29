//! The writer keys and the empty registers of one cell.

use rtdb_cell::maintenance::due_store::DueStore;

pub fn key(n: u8) -> [u8; 32] {
    [n; 32]
}

pub fn registers() -> DueStore {
    DueStore::in_memory()
}
