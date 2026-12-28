#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/domain/src/pool/pool_w38_step.rs"]
mod pool_w38_step;
#[path = "../../../rust/crates/reclaim/src/due/due_step.rs"]
mod due_step;

mod laws;

fn main() {}
