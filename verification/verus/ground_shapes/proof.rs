#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/hull_step.rs"]
mod hull_step;
#[path = "../../../rust/crates/geometry/src/extent_step.rs"]
mod extent_step;
#[path = "../../../rust/crates/geometry/src/line_step.rs"]
mod line_step;
#[path = "../../../rust/crates/geometry/src/surface_step.rs"]
mod surface_step;
#[path = "../../../rust/crates/geometry/src/pattern_step.rs"]
mod pattern_step;

mod laws;

fn main() {}
