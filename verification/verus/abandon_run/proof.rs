#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::{contract::{Next, Plan}, outcome::Outcome};
}

#[path = "../../../rust/crates/effects/src/plan/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/writer/src/pipeline/writer/abandon_run.rs"]
mod abandon_run;

mod laws;

fn main() {}
