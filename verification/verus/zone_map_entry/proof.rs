#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/zone_map/entry.rs"]
mod entry;

mod laws;

fn main() {}
