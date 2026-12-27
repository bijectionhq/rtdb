#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/publish_record_step.rs"]
pub mod publish_record_step;

#[path = "../../../rust/crates/catalog/src/registry/registry_step.rs"]
pub mod registry_step;

#[path = "../../../rust/crates/cell-membership/src/membership/membership_step.rs"]
pub mod membership_step;

#[path = "../../../rust/crates/writer/src/pipeline/erasure/erasure_step.rs"]
pub mod erasure_step;

#[path = "../../../rust/crates/row-deadlines/src/deadline_step.rs"]
pub mod deadline_step;
#[path = "../../../rust/crates/attachment/src/timer/target_step.rs"]
pub mod target_step;

mod laws;

fn main() {}
