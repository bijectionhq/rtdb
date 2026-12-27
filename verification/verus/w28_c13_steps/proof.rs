#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/pool-feed/src/page_step.rs"]
mod page_step;
#[path = "../../../rust/crates/pool-feed/src/ring_step.rs"]
mod ring_step;
#[path = "../../../rust/crates/tx/src/transact/unnamed_label_step.rs"]
mod unnamed_label_step;
#[path = "../../../rust/crates/cell/src/floor_evidence/floor_step.rs"]
mod floor_step;
#[path = "../../../rust/crates/columnar/src/documents/union_step.rs"]
mod union_step;
#[path = "../../../rust/crates/host/src/worker_step.rs"]
mod worker_step;
#[path = "../../../rust/crates/frame-evidence/src/audit/placed.rs"]
mod placed;

mod laws;

fn main() {}
