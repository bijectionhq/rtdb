#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/contract.rs"]
pub mod contract;
#[path = "../../../rust/crates/effects/src/actor/passes.rs"]
pub mod passes;
pub mod actor { pub use crate::{contract, passes}; }

#[path = "../../../rust/crates/cell/src/maintenance/due_runner/director.rs"]
mod director;

mod laws;

fn main() {}
