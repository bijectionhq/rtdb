#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/admission_step.rs"]
mod admission_step;

#[path = "../../../rust/crates/geometry/src/arcs/arc_step.rs"]
mod arc_step;

#[path = "../../../rust/crates/geometry/src/encounters/time_step.rs"]
mod time_step;

#[path = "../../../rust/crates/geometry/src/union/contributions.rs"]
mod contributions;

mod laws;

fn main() {}
