#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/lifecycle/acts/pending_resume.rs"]
mod pending_resume;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/resume_run.rs"]
mod resume_run;

mod laws;

fn main() {}
