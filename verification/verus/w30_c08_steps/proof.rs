#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/shadow-pager/src/pager/pager_step.rs"]
mod pager_step;
#[path = "../../../rust/crates/group-commit/src/runner/runner_step.rs"]
mod runner_step;
#[path = "../../../rust/crates/sstable/src/bloom/bloom_step.rs"]
mod bloom_step;
#[path = "../../../rust/crates/typed/src/judge/judge_w30_step.rs"]
mod judge_w30_step;

mod laws;

fn main() {}
