#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/log/src/staging_w50_step.rs"]
mod staging_w50_step;
#[path = "../../../rust/crates/log/src/scoped_head/judge_w50_step.rs"]
mod judge_w50_step;
#[path = "../../../rust/crates/log/src/scoped_head/register_w50_step.rs"]
mod register_w50_step;
#[path = "../../../rust/crates/log/src/scoped_head/last_question_w50_step.rs"]
mod last_question_w50_step;

mod laws;

fn main() {}
