#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/format/src/dod/directory.rs"]
mod directory;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

mod laws;

fn main() {}
