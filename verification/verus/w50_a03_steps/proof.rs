#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/lifecycle/acts/unbound_run.rs"]
mod unbound_run;

#[path = "../../../rust/crates/cell/src/lifecycle/acts/terminal/terminal_w50_step.rs"]
mod terminal_w50_step;
#[path = "../../../rust/crates/cell/src/disposal/disposal_w50_step.rs"]
mod disposal_w50_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/admission/admission_w50_step.rs"]
mod admission_w50_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/operations/operations_w50_step.rs"]
mod operations_w50_step;

mod laws;

fn main() {}
