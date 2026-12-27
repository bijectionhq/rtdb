#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/exclusive.rs"]
pub mod exclusive;
pub mod actor { pub use crate::exclusive; }

#[path = "../../../rust/crates/cell-registers/src/passes/cadence.rs"]
mod cadence;

#[path = "../../../rust/crates/cell-registers/src/passes/driver.rs"]
mod driver;

mod laws;

fn main() {}
