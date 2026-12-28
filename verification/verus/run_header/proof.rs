#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/run_index/prefix.rs"]
mod prefix;
#[path = "../../../rust/crates/format/src/run_index/header.rs"]
mod header;

mod laws;

fn main() {}
