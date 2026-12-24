#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/run_index/prefix.rs"]
mod prefix;
#[path = "../../../rust/crates/format/src/run_index/header.rs"]
mod header;

mod laws;

fn main() {}
