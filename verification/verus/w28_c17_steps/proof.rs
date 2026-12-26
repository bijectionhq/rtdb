#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/contract.rs"]
pub mod contract;
pub mod actor { pub use crate::contract; }

#[path = "../../../rust/crates/cell/src/control/balancer/attach_turns.rs"]
mod attach_turns;
#[path = "../../../rust/crates/cell/src/lifecycle/placement_step.rs"]
mod placement_step;

mod laws;

fn main() {}
