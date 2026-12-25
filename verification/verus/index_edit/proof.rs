#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/transaction/index_step.rs"]
mod index_step;
#[path = "../../../rust/crates/tx/src/transact/index_change.rs"]
mod index_change;

mod laws;

fn main() {}
