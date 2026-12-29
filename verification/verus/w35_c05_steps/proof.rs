#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/float.rs"]
mod float;
#[path = "../../../datum/geometry/src/predicates/predicates_w35_step.rs"]
mod predicates_w35_step;
#[path = "../../../rust/crates/writer/src/pipeline/bound_reclaim/bound_reclaim_w35_step.rs"]
mod bound_reclaim_w35_step;

mod laws;

fn main() {}
