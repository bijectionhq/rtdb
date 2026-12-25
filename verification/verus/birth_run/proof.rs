#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/own_birth.rs"]
mod own_birth;

#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/birth_run.rs"]
mod birth_run;

mod laws;

fn main() {}
