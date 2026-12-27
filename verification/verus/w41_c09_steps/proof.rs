#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/lineage/lineage_w41_step.rs"]
mod lineage_w41_step;
#[path = "../../../rust/crates/budget/src/admission/admission_w41_step.rs"]
mod admission_w41_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/replay_w41_step.rs"]
mod replay_w41_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness/witness_w41_step.rs"]
mod witness_w41_step;
#[path = "../../../rust/crates/typed-memory/src/memory/snapshot/materialized/materialized_w41_step.rs"]
mod materialized_w41_step;
#[path = "../../../rust/crates/lineage/src/lineage/fork_retention/fork_retention_w41_step.rs"]
mod fork_retention_w41_step;
#[path = "../../../rust/crates/log/src/ended/ended_w41_step.rs"]
mod ended_w41_step;
#[path = "../../../rust/crates/typed-model/src/model/model_w41_step.rs"]
mod model_w41_step;

mod laws;

fn main() {}
