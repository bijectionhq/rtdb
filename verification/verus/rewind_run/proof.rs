#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/writer/src/pipeline/restore/order_step.rs"]
mod order_step;
#[path = "../../../rust/crates/writer/src/pipeline/restore/rewind_run.rs"]
mod rewind_run;

mod laws;

fn main() {}
