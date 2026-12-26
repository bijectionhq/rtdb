#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/exclusive.rs"]
pub mod exclusive;
pub mod actor { pub use crate::exclusive; }

#[path = "../../../rust/crates/cell/src/residency/held_step.rs"]
mod held_step;
#[path = "../../../rust/crates/cell/src/residency/held_driver.rs"]
mod held_driver;
#[path = "../../../rust/crates/cell/src/agent/residency_step.rs"]
mod residency_step;

mod laws;

fn main() {}
