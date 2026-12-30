#![feature(proc_macro_hygiene)]

extern crate self as rtdb_run_plan;

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
pub use contract::{Next, Plan};

#[path = "../../../rust/crates/writer/src/restore_plan/show_run.rs"]
pub mod show_run;

mod laws;

fn main() {}
