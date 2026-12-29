#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/admission_step.rs"]
mod admission_step;

#[path = "../../../datum/geometry/src/arcs/arc_step.rs"]
mod arc_step;

#[path = "../../../datum/geometry/src/encounters/time_step.rs"]
mod time_step;

#[path = "../../../datum/geometry/src/union/contributions.rs"]
mod contributions;

mod laws;

fn main() {}
