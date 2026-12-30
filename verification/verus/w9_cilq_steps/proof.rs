#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index-witness/src/witness/witness_step.rs"]
pub mod witness_step;

#[path = "../../../rust/crates/query/src/operators/spill_step.rs"]
pub mod spill_step;

#[path = "../../../rust/crates/unit-store/src/lineage/fork_fence/fork_fence_step.rs"]
pub mod fork_fence_step;

#[path = "../../../rust/crates/cell/src/maintenance/executor/executor_step.rs"]
pub mod executor_step;

#[path = "../../../rust/crates/cell/src/control/control_step.rs"]
pub mod control_step;

#[path = "../../../rust/crates/cell-registers/src/records/names/names_step.rs"]
pub mod names_step;

#[path = "../../../rust/crates/eval/src/parameters_step.rs"]
pub mod parameters_step;

mod laws;

fn main() {}
