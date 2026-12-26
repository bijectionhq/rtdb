#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/unit-store/src/remembered_rows_step.rs"]
mod remembered_rows_step;
#[path = "../../../rust/crates/fold-persisted/src/snapshot/drops/generation_step.rs"]
mod generation_step;

mod laws;

fn main() {}
