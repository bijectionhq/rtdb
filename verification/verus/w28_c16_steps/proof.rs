#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/order/matching_step.rs"]
mod matching_step;
#[path = "../../../rust/crates/cell-records/src/standing/lawful_step.rs"]
mod lawful_step;
#[path = "../../../rust/crates/cell-records/src/standing/next_step.rs"]
mod next_step;
#[path = "../../../rust/crates/history/src/fence_evidence_step.rs"]
mod fence_evidence_step;
#[path = "../../../rust/crates/host/src/pool_kek_step.rs"]
mod pool_kek_step;

mod laws;

fn main() {}
