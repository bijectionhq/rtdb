#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/batch/event_columns.rs"]
mod event_columns;

mod laws;

fn main() {}
