#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/model/model_step.rs"]
mod model_step;
#[path = "../../../rust/crates/typed-model/src/bound/bound_step.rs"]
mod bound_step;
#[path = "../../../rust/crates/typed-model/src/fence/fence_step.rs"]
mod fence_step;
#[path = "../../../rust/crates/typed-model/src/workspace/workspace_step.rs"]
mod workspace_step;
#[path = "../../../rust/crates/typed-memory/src/memory/retention_step.rs"]
mod retention_step;
#[path = "../../../rust/crates/typed-memory/src/memory/source_step.rs"]
mod source_step;
#[path = "../../../rust/crates/typed-memory/src/memory/submissions_step.rs"]
mod submissions_step;
#[path = "../../../rust/crates/typed-memory/src/memory/decided_step.rs"]
mod decided_step;

mod laws;

fn main() {}
