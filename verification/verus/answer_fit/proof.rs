#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/verbs/acknowledge_step.rs"]
mod acknowledge_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/floors/admission_step.rs"]
mod admission_step;
mod laws;
#[path = "../../../rust/crates/adapter-services/src/verbs/answer_step.rs"]
mod answer_step;

fn main() {}
