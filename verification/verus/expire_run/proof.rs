#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/lifecycle/acts/expire_run.rs"]
mod expire_run;

#[path = "../../../rust/crates/cell-registers/src/records/fork_step.rs"]
mod fork_step;

mod laws;

fn main() {}
