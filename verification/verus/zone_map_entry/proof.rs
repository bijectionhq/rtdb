#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/zone_map/entry.rs"]
mod entry;

mod laws;

fn main() {}
