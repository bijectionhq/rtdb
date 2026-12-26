#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/maintained/ranked_state/ranked_change_step.rs"]
mod ranked_change_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/pass_step.rs"]
mod pass_step;
#[path = "../../../rust/crates/lang/src/functions/period/period_step.rs"]
mod period_step;
#[path = "../../../rust/crates/writer/src/pipeline/fences/enrollment_step.rs"]
mod enrollment_step;
#[path = "../../../rust/crates/cell-records/src/records/fork/attach_end_step.rs"]
mod attach_end_step;
#[path = "../../../rust/crates/index/src/section/part/part_step.rs"]
mod part_step;

mod laws;

fn main() {}
