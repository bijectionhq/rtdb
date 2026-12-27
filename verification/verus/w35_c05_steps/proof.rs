#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/predicates/predicates_w35_step.rs"]
mod predicates_w35_step;
#[path = "../../../rust/crates/lsm-compactor/src/manifest/manifest_w35_step.rs"]
mod manifest_w35_step;
#[path = "../../../rust/crates/writer/src/pipeline/bound_reclaim/bound_reclaim_w35_step.rs"]
mod bound_reclaim_w35_step;

mod laws;

fn main() {}
