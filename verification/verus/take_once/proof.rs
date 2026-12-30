#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query/src/operators/row_chains.rs"]
mod row_chains;

#[path = "../../../rust/crates/query/src/operators/take_once.rs"]
mod take_once;

mod laws;

fn main() {}
