#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/residency/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/cell/src/agent/queue_step.rs"]
mod queue_step;

mod laws;

fn main() {}
