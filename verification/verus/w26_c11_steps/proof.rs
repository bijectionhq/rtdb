#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/domain/src/rendezvous_step.rs"]
mod rendezvous_step;
#[path = "../../../rust/crates/geometry/src/binding_step.rs"]
mod binding_step;
#[path = "../../../rust/crates/log/src/database_scope/end_step.rs"]
mod end_step;
#[path = "../../../rust/crates/log/src/database_scope/head_acts_step.rs"]
mod head_acts_step;
#[path = "../../../rust/crates/tx/src/replay/compared_step.rs"]
mod compared_step;
#[path = "../../../rust/crates/typed/src/judge/removals_step.rs"]
mod removals_step;
#[path = "../../../rust/crates/typed/src/read/empty_range/occupied.rs"]
mod occupied;

mod laws;

fn main() {}
