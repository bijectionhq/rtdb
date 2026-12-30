#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/query/src/operators/sort/bound_cutoff.rs"]
mod production;
#[path = "../../../rust/crates/query/src/operators/sort/flat_order_step.rs"]
mod flat_order_step;

mod laws;

fn main() {}
