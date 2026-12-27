#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/adapter-api/src/typed/submit_refusal/submit_refusal_w50_step.rs"]
mod submit_refusal_w50_step;
#[path = "../../../rust/crates/adapter-api/src/v1/tables/causes_w50_step.rs"]
mod causes_w50_step;
#[path = "../../../rust/crates/adapter-api/src/typed/changes/changes_step.rs"]
mod changes_step;

mod laws;

fn main() {}
