#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim-ledger/src/collection/key_step.rs"]
mod key_step;

#[path = "../../../rust/crates/reclaim-ledger/src/collection/drop_step.rs"]
mod drop_step;

#[path = "../../../rust/crates/gc/src/ring_step.rs"]
mod ring_step;

#[path = "../../../rust/crates/gc/src/disposal_plan.rs"]
mod disposal_plan;

mod laws;

fn main() {}
