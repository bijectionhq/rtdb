#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-core/src/erasure/posting_step.rs"]
mod posting_step;

#[path = "../../../rust/crates/erasure/src/passes/erasure/taken_step.rs"]
mod taken_step;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/carried_step.rs"]
mod carried_step;

mod laws;

fn main() {}
