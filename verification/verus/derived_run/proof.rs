#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/writer/src/pipeline/flush/derived_step.rs"]
mod derived_step;

#[path = "../../../rust/crates/writer/src/pipeline/flush/derived_run.rs"]
mod derived_run;

mod laws;

fn main() {}
