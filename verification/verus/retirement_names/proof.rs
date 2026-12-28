#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/keyed.rs"]
pub mod keyed;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/object_names.rs"]
pub mod object_names;

mod laws;

fn main() {}
