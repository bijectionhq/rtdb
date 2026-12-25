#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/algebra/members.rs"]
pub mod members;
pub mod algebra { pub use crate::members; }

#[path = "../../../rust/crates/erasure/src/passes/erasure/joins.rs"]
mod joins;
#[path = "../../../rust/crates/erasure/src/passes/erasure/asked_step.rs"]
mod asked_step;

mod laws;

fn main() {}
