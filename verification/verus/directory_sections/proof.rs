#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/page_directory/sections.rs"]
mod sections;

mod laws;

fn main() {}
