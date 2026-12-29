#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/standardize_w29_step.rs"]
mod standardize_w29_step;
#[path = "../../../datum/geometry/src/union/contributions.rs"]
mod contributions;
#[path = "../../../datum/geometry/src/union_step.rs"]
mod union_step;
#[path = "../../../datum/geometry/src/union_cost_step.rs"]
mod union_cost_step;
#[path = "../../../datum/geometry/src/union_w29_step.rs"]
mod union_w29_step;

mod laws;

fn main() {}
