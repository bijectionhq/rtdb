#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/family/transaction/transaction_w30_step.rs"]
mod transaction_w30_step;
#[path = "../../../rust/crates/log/src/scoped_head/scoped_head_w30_step.rs"]
mod scoped_head_w30_step;
#[path = "../../../rust/crates/group-commit/src/pipeline/pipeline_step.rs"]
mod pipeline_step;
#[path = "../../../rust/crates/uring-shell/src/ring/ring_step.rs"]
mod ring_step;

mod laws;

fn main() {}
