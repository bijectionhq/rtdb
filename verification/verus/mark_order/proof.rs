#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/fold-core/src/erasure/mark_step.rs"]
mod mark_step;

mod laws;

fn main() {}
