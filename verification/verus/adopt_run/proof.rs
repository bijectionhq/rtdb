#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/cell/src/lifecycle/succession.rs"]
pub mod succession;
pub mod lifecycle {
    pub use crate::succession;
}

#[path = "../../../rust/crates/cell/src/lifecycle/seats/adopt_run.rs"]
mod adopt_run;

mod laws;

fn main() {}
