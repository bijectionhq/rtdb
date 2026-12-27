#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/query-operators/src/keys/purpose.rs"]
mod purpose;

mod laws;

fn main() {}
