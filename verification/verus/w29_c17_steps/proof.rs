#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/local/family/family_w29_step.rs"]
mod family_w29_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/fork/fork_w29_step.rs"]
mod fork_w29_step;
#[path = "../../../rust/crates/query/src/sections/read/read_w29_step.rs"]
mod read_w29_step;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/ranked_state/ranked_state_w29_step.rs"]
mod ranked_state_w29_step;

mod laws;

fn main() {}
