#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-registers/src/records/routes/phase_step.rs"]
mod phase_step;
#[path = "../../../rust/crates/fold-persisted/src/row_groups_step.rs"]
mod row_groups_step;
#[path = "../../../rust/crates/typed-model/src/operators/query/aggregate_step.rs"]
mod aggregate_step;
#[path = "../../../rust/crates/cell-registers/src/records/routes/transition_step.rs"]
mod transition_step;
#[path = "../../../rust/crates/fold-persisted/src/history/lineage_step.rs"]
mod lineage_step;
#[path = "../../../rust/crates/dr-recovery/src/family_head/recovery/shipped_step.rs"]
mod shipped_step;
#[path = "../../../rust/crates/query-scan/src/observation_step.rs"]
mod observation_step;

mod laws;

fn main() {}
