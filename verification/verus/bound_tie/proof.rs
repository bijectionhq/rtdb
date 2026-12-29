#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/query-operators/src/sort/bound_cutoff.rs"]
pub mod bound_cutoff;

#[path = "../../../rust/crates/query-scan/src/bound_tie.rs"]
pub mod bound_tie;

mod laws;

fn main() {}
