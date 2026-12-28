#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/client-api/src/decision/decision_w50_step.rs"]
mod decision_w50_step;
#[path = "../../../rust/crates/query/src/judge/judge_w50_step.rs"]
mod judge_w50_step;

mod laws;

fn main() {}
