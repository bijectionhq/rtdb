#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/session/src/serving/multi/cut_step.rs"]
mod cut_step;
#[path = "../../../rust/crates/host/src/driver/ending_step.rs"]
mod ending_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/section_sizes/section_step.rs"]
mod section_step;
#[path = "../../../rust/crates/storage-encoding/src/canonical_size/size_step.rs"]
mod size_step;

mod laws;

fn main() {}
