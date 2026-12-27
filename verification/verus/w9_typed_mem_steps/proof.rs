#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/operators/seek/seek_step.rs"]
mod seek_step;
#[path = "../../../rust/crates/typed-model/src/planning/planning_step.rs"]
mod planning_step;
#[path = "../../../rust/crates/typed-model/src/recorded_answer/recorded_answer_step.rs"]
mod recorded_answer_step;
#[path = "../../../rust/crates/typed-model/src/query/query_step.rs"]
mod query_step;
#[path = "../../../rust/crates/typed-model/src/read/primary/primary_step.rs"]
mod primary_step;
#[path = "../../../rust/crates/typed-memory/src/memory/purge_step.rs"]
mod purge_step;

mod laws;

fn main() {}
