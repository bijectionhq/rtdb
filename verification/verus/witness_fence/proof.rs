#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/unit-store/src/ephemeral/fence_step.rs"]
mod fence_step;
#[path = "../../../rust/crates/unit-store/src/ephemeral/reserve_run.rs"]
mod reserve_run;
#[path = "../../../rust/crates/unit-store/src/ephemeral/hold_run.rs"]
mod hold_run;

mod laws;

fn main() {}
