#![feature(proc_macro_hygiene)]

extern crate self as rtdb_run_plan;

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
pub use contract::{Next, Plan};

#[path = "../../../rust/crates/writer/src/restore_plan/give_up_run.rs"]
mod give_up_run;

mod laws;

fn main() {}
