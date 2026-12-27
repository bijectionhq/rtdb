#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/replication/observation/observation_step.rs"]
mod observation_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/fork/fork_w29_step.rs"]
mod fork_w29_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/fork/fork_w34_step.rs"]
mod fork_w34_step;

mod laws;

fn main() {}
