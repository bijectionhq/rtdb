#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/encode/encode_step.rs"]
mod encode_step;
#[path = "../../../rust/crates/cell-due/src/due_runner/firing/firing_step.rs"]
mod firing_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/parking/parking_step.rs"]
mod parking_step;

mod laws;

fn main() {}
