#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/generator/generator_step.rs"]
mod generator_step;
#[path = "../../../rust/crates/writer/src/pipeline/erasure/hold/hold_step.rs"]
mod hold_step;
#[path = "../../../rust/crates/host/src/config/bounded/bounded_step.rs"]
mod bounded_step;
#[path = "../../../rust/crates/cell-due/src/due_runner/row_deadlines/row_deadlines_step.rs"]
mod row_deadlines_step;
#[path = "../../../rust/crates/geometry/src/predicates/predicates_step.rs"]
mod predicates_step;
#[path = "../../../rust/crates/adapter-api/src/typed/append/append_step.rs"]
mod append_step;

mod laws;

fn main() {}
