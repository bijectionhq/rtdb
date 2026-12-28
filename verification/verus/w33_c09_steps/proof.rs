#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/local-log/src/simulation/simulation_step.rs"]
mod simulation_step;
#[path = "../../../rust/crates/typed-model/src/replication/replication_w33_step.rs"]
mod replication_w33_step;
#[path = "../../../rust/crates/typed-memory/src/replication/ending_step.rs"]
mod ending_step;
#[path = "../../../rust/crates/cell-registers/src/records/routes/routes_w33_step.rs"]
mod routes_w33_step;
#[path = "../../../rust/crates/cell/src/head_evidence_w33_step.rs"]
mod head_evidence_w33_step;
#[path = "../../../rust/crates/unit-store/src/lineage/fork_fence/gate/gate_step.rs"]
mod gate_step;
#[path = "../../../rust/crates/unit-store/src/lineage/fork_fence/gate/gate_w33_step.rs"]
mod gate_w33_step;
#[path = "../../../rust/crates/maintenance/src/merge/merge_w33_step.rs"]
mod merge_w33_step;

mod laws;

fn main() {}
