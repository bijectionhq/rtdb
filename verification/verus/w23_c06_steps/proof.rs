#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/storage-encoding/src/object_step.rs"]
mod object_step;
#[path = "../../../rust/crates/catalog/src/erasure_stage_step.rs"]
mod erasure_stage_step;
#[path = "../../../rust/crates/catalog/src/erasure_behind_step.rs"]
mod erasure_behind_step;
#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/predicates/segment_distance_step.rs"]
mod segment_distance_step;
#[path = "../../../rust/crates/host/src/read_demand_step.rs"]
mod read_demand_step;
#[path = "../../../rust/crates/reclaim/src/evidence_step.rs"]
mod evidence_step;

mod laws;

fn main() {}
