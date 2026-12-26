#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/budget.rs"]
mod budget;

#[path = "../../../rust/crates/log/src/append_capacity_step.rs"]
mod append_capacity_step;

#[path = "../../../rust/crates/log/src/append_capacity/pacing.rs"]
mod pacing;

#[path = "../../../rust/crates/log/src/append_capacity/samples.rs"]
mod samples;

mod laws;

fn main() {}
