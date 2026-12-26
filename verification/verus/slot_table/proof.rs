#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/slot_table.rs"]
mod slot_table;

#[path = "../../../rust/crates/query-operators/src/flat_keys/cell.rs"]
mod cell;
#[path = "../../../rust/crates/query-operators/src/flat_keys/flat_keys_step.rs"]
mod flat_keys_step;

mod laws;

fn main() {}
