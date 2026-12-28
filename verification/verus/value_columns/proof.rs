#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/sequence.rs"]
pub mod sequence;

#[path = "../../../rust/crates/columnar/src/run_ends.rs"]
pub mod run_ends;

#[path = "../../../rust/crates/columnar/src/union_places.rs"]
pub mod union_places;

mod laws;

fn main() {}
