#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/stage.rs"]
mod stage;

#[path = "../../../rust/crates/cell/src/lifecycle/succession.rs"]
pub mod succession;
pub mod lifecycle {
    pub use crate::succession;
}

#[path = "../../../rust/crates/cell/src/lifecycle/seats/retire_run.rs"]
mod retire_run;

mod laws;

fn main() {}
