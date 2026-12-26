#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/standardize_w29_step.rs"]
mod standardize_w29_step;
#[path = "../../../rust/crates/geometry/src/union/contributions.rs"]
mod contributions;
#[path = "../../../rust/crates/geometry/src/union_step.rs"]
mod union_step;
#[path = "../../../rust/crates/geometry/src/union_cost_step.rs"]
mod union_cost_step;
#[path = "../../../rust/crates/geometry/src/union_w29_step.rs"]
mod union_w29_step;

mod laws;

fn main() {}
