#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/history/expiry_carries/checkpoint.rs"]
mod expiry_carries_step;

#[path = "../../../rust/crates/writer/src/pipeline/lineage_masks_step.rs"]
mod lineage_masks_step;
#[path = "../../../rust/crates/grpc-flight/src/flight_step.rs"]
mod flight_step;
#[path = "../../../rust/crates/query-scan/src/point_settling_step.rs"]
mod point_settling_step;

#[path = "../../../rust/crates/adapter-api/src/evidence/database_end_step.rs"]
mod database_end_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/pool_step.rs"]
mod pool_step;

mod laws;

fn main() {}
