#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/erasure/erasure_w31_step.rs"]
mod erasure_w31_step;
#[path = "../../../rust/crates/typed-memory/src/durable/archive/archive_step.rs"]
mod archive_step;
#[path = "../../../rust/crates/typed/src/submit/reaction/decision/decision_w31_step.rs"]
mod decision_w31_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decisions_w31_step.rs"]
mod decisions_w31_step;

mod laws;

fn main() {}
