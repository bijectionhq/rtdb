#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/local/family_w42_step.rs"]
mod family_w42_step;
#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs_w42_step.rs"]
mod logkeeper_logs_w42_step;
#[path = "../../../rust/crates/ipc/src/lib_w42_step.rs"]
mod lib_w42_step;

mod laws;

fn main() {}
