#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/format/src/dod/directory.rs"]
mod directory;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;

mod laws;

fn main() {}
