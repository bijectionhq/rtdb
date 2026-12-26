#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/transact/checked_step.rs"]
mod checked_step;
#[path = "../../../rust/crates/blob/src/publish_step.rs"]
mod publish_step;
#[path = "../../../rust/crates/fold-persisted/src/history/global_generations_step.rs"]
mod global_generations_step;

mod laws;

fn main() {}
