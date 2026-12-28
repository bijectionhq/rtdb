#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim-ledger/src/collection/log_retirement_step.rs"]
pub mod log_retirement_step;
#[path = "../../../rust/crates/reclaim-ledger/src/deadline_step.rs"]
pub mod deadline_step;

mod laws;

fn main() {}
