#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim/src/cold_erasure_step.rs"]
mod cold_erasure_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/fence_recovery_step.rs"]
mod fence_recovery_step;
#[path = "../../../rust/crates/host/src/reactors_step.rs"]
mod reactors_step;
#[path = "../../../rust/crates/query-operators/src/row_batch_policy_step.rs"]
mod row_batch_policy_step;
#[path = "../../../rust/crates/value/src/relay_step.rs"]
mod relay_step;
#[path = "../../../rust/crates/adapter-server/src/protocol/fences_step.rs"]
mod fences_step;

mod laws;

fn main() {}
