#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/contract.rs"]
pub mod contract;
pub mod actor { pub use crate::contract; }

#[path = "../../../rust/crates/cell/src/control/balancer/balancer_step.rs"]
mod balancer_step;

fn main() {}
