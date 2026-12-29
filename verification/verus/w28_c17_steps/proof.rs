#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/contract.rs"]
pub mod contract;
pub mod actor { pub use crate::contract; }

#[path = "../../../rust/crates/cell-registers/src/passes/cadence.rs"]
mod cadence;

#[path = "../../../rust/crates/cell/src/lifecycle/placement_step.rs"]
mod placement_step;

fn main() {}
