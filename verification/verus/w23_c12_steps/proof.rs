#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-registers/src/records/receipt_clock_step.rs"]
mod receipt_clock_step;
#[path = "../../../rust/crates/fold-persisted/src/history/lineage_mask_step.rs"]
mod lineage_mask_step;
#[path = "../../../rust/crates/keys/src/bucket/memory_step.rs"]
mod memory_step;
#[path = "../../../rust/crates/maintenance/src/jobs/domain/index_planning_step.rs"]
mod index_planning_step;
#[path = "../../../rust/crates/query-scan/src/scan_tasks_step.rs"]
mod scan_tasks_step;
#[path = "../../../rust/crates/unit-store/src/artefact_io/input_step.rs"]
mod input_step;

mod laws;

fn main() {}
