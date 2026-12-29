#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/lifecycle/seats/leave_run.rs"]
mod leave_run;

#[path = "../../../rust/crates/cell/src/lifecycle/seats/movement_step.rs"]
mod movement_step;

mod laws;

fn main() {}
