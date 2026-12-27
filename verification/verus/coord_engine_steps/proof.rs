#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/publish_record_step.rs"]
pub mod publish_record_step;

#[path = "../../../rust/crates/catalog/src/registry/registry_step.rs"]
pub mod registry_step;

#[path = "../../../rust/crates/schema-vocab/src/built_in_schema.rs"]
pub mod built_in_schema;

#[path = "../../../rust/crates/cell-membership/src/membership/membership_step.rs"]
pub mod membership_step;

#[path = "../../../rust/crates/writer/src/pipeline/erasure/erasure_step.rs"]
pub mod erasure_step;


mod laws;

fn main() {}
