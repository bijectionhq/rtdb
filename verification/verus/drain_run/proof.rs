#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/writer/src/pipeline/flush/root_basis.rs"]
mod root_basis;

#[path = "../../../rust/crates/writer/src/pipeline/flush/drain_run.rs"]
mod drain_run;

mod laws;

fn main() {}
