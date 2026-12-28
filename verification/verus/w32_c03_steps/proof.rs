#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/frame-evidence/src/decision_log_step.rs"]
mod decision_log_step;
#[path = "../../../rust/crates/typed-memory/src/durable/local/family/family_w32_step.rs"]
mod family_w32_step;

mod laws;

fn main() {}
