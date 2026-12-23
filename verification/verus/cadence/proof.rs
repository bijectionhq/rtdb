#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/exclusive.rs"]
pub mod exclusive;
pub mod actor { pub use crate::exclusive; }

#[path = "../../../rust/crates/cell/src/passes/cadence.rs"]
mod cadence;

mod laws;

fn main() {}
