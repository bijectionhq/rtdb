#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;
extern crate self as rtdb_restore_plan;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/restore-plan/src/show_run.rs"]
pub mod show_run;
#[path = "../../../rust/crates/writer/src/pipeline/restore/show_step.rs"]
mod show_step;

mod laws;

fn main() {}
