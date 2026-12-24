#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/row_chains.rs"]
mod row_chains;

#[path = "../../../rust/crates/query-operators/src/take_once.rs"]
mod take_once;

mod laws;

fn main() {}
