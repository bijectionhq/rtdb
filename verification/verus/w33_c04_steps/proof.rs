#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/obligations/derive_step.rs"]
mod due_w33_step;
#[path = "../../../rust/crates/typed-memory/src/memory/local_receipt/local_receipt_step.rs"]
mod local_receipt_step;

mod laws;

fn main() {}
