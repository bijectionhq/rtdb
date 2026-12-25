#![feature(proc_macro_hygiene)]

extern crate self as rtdb_columnar;

#[path = "../../../rust/crates/columnar/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/batch/event_columns.rs"]
mod event_columns;

mod laws;

fn main() {}
