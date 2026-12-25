#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/batch/cell_rules.rs"]
mod cell_rules;

mod laws;

fn main() {}
