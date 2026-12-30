#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/query/src/operators/keys/purpose.rs"]
mod purpose;

mod laws;

fn main() {}
