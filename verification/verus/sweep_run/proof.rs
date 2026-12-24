#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/row-deadlines/src/head_fence.rs"]
mod head_fence;
#[path = "../../../rust/crates/row-deadlines/src/sweep_run.rs"]
mod sweep_run;

mod laws;

fn main() {}
