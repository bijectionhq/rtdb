#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/fold-core/src/erasure/bound_step.rs"]
mod bound_step;

mod laws;

fn main() {}
