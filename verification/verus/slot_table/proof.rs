#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/slot_table.rs"]
mod slot_table;

#[path = "../../../rust/crates/query-operators/src/flat_keys/cell.rs"]
mod cell;

mod laws;

fn main() {}
