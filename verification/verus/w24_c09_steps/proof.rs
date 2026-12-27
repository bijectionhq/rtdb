#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-membership/src/dispatch_step.rs"]
mod dispatch_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit_refusal_step.rs"]
mod submit_refusal_step;
#[path = "../../../rust/crates/cell/src/store_admission_step.rs"]
mod store_admission_step;
#[path = "../../../rust/crates/schema-vocab/src/relation_types_step.rs"]
mod relation_types_step;
#[path = "../../../rust/crates/adapter-services/src/data/service/call_step.rs"]
mod call_step;

mod laws;

fn main() {}
