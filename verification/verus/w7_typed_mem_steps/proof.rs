#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/schema/src/model/model_step.rs"]
mod model_step;
#[path = "../../../rust/crates/bounds/src/bound/bound_step.rs"]
mod bound_step;
#[path = "../../../rust/crates/budget/src/workspace/workspace_step.rs"]
mod workspace_step;

mod laws;

fn main() {}
