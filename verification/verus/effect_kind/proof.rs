#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/record_effect/kind.rs"]
mod effect_kind;

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/epochs/advance_step.rs"]
mod advance_step;
pub mod epochs { pub use crate::advance_step::Entry; }

mod laws;

fn main() {}
