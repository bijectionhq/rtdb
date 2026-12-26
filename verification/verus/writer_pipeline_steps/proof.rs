#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/writer/plan_step.rs"]
mod writer_plan;
#[path = "../../../rust/crates/writer/src/pipeline/writer/member_start/start_step.rs"]
mod start_step;
#[path = "../../../rust/crates/writer/src/pipeline/flush/plan_step.rs"]
mod flush_plan;
#[path = "../../../rust/crates/writer/src/pipeline/restore/plan_step.rs"]
mod restore_plan;

mod laws;

fn main() {}
