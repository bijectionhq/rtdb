#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/query-operators/src/sort/bound_cutoff.rs"]
mod production;

mod laws;

fn main() {}
