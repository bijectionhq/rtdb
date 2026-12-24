#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/writer/src/pipeline/writer/commit_run.rs"]
mod commit_run;
#[path = "../../../rust/crates/writer/src/pipeline/erasure/finish_run.rs"]
mod finish_run;

mod laws;

fn main() {}
