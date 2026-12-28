#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/wide_step.rs"]
mod wide_step;
#[path = "../../../rust/crates/format-keys/src/vector_index_spec_step.rs"]
mod vector_index_spec_step;
#[path = "../../../rust/crates/cell/src/lifecycle/move_fence_step.rs"]
mod move_fence_step;
#[path = "../../../rust/crates/reclaim-ledger/src/held_answers_step.rs"]
mod held_answers_step;
#[path = "../../../rust/crates/adapter-services/src/admin/maintenance_step.rs"]
mod maintenance_step;
#[path = "../../../rust/crates/adapter-services/src/ingress_call_step.rs"]
mod ingress_call_step;

mod laws;

fn main() {}
