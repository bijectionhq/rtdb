#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/seek/window_step.rs"]
mod window_step;
#[path = "../../../rust/crates/columnar/src/hash/vector_step.rs"]
mod vector_step;
#[path = "../../../rust/crates/tx/src/transact/transact_step.rs"]
mod transact_step;
#[path = "../../../rust/crates/catalog/src/unit_segments/segment_step.rs"]
mod segment_step;
#[path = "../../../rust/crates/keys/src/family_head/recovery/replaced/replaced_step.rs"]
mod replaced_step;
#[path = "../../../rust/crates/cell-records/src/fences/census/census_step.rs"]
mod census_step;

mod laws;

fn main() {}
