#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/served/src/served/ledger/tail_end/tail_end_step.rs"]
mod tail_end_step;
#[path = "../../../rust/crates/domain/src/pool/pool_w38_step.rs"]
mod pool_w38_step;
#[path = "../../../rust/crates/reclaim/src/due/due_step.rs"]
mod due_step;

mod laws;

fn main() {}
