#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/erasure/src/passes/collection/end_run.rs"]
mod end_run;
#[path = "../../../rust/crates/erasure/src/progress/closing_step.rs"]
mod closing_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/send_run.rs"]
mod send_run;

mod laws;

fn main() {}
