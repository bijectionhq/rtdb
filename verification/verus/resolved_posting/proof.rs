#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-core/src/erasure/posting_step.rs"]
mod posting_step;

#[path = "../../../rust/crates/erasure/src/passes/erasure/taken_step.rs"]
mod taken_step;

mod laws;

fn main() {}
