#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/history/expiry_carries/checkpoint.rs"]
mod expiry_carries_step;

#[path = "../../../rust/crates/writer/src/pipeline/lineage_masks_step.rs"]
mod lineage_masks_step;
#[path = "../../../rust/crates/format/src/ipc/flight_step.rs"]
mod flight_step;
#[path = "../../../rust/crates/query-scan/src/point_settling_step.rs"]
mod point_settling_step;

mod laws;

fn main() {}
