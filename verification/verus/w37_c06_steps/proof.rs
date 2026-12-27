#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/served/ledger/rows/rows_step.rs"]
mod rows_step;
#[path = "../../../rust/crates/adapter-api/src/status/received/received_step.rs"]
mod received_step;

mod laws;

fn main() {}
