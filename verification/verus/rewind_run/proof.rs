#![feature(proc_macro_hygiene)]

extern crate self as rtdb_run_plan;

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
pub use contract::{Next, Plan};

#[path = "../../../rust/crates/restore-plan/src/order_step.rs"]
mod order_step;
#[path = "../../../rust/crates/restore-plan/src/rewind_run.rs"]
mod rewind_run;

mod laws;

fn main() {}
