#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/erasure/erasure_w31_step.rs"]
mod erasure_w31_step;
#[path = "../../../rust/crates/derivation/src/archive/archive_step.rs"]
mod archive_step;
#[path = "../../../rust/crates/typed/src/submit/wakeup_lane/decision/decision_w31_step.rs"]
mod decision_w31_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decisions_w31_step.rs"]
mod decisions_w31_step;

mod laws;

fn main() {}
