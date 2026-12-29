#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/float.rs"]
mod float;
#[path = "../../../datum/geometry/src/hull_step.rs"]
mod hull_step;
#[path = "../../../datum/geometry/src/extent_step.rs"]
mod extent_step;
#[path = "../../../datum/geometry/src/line_step.rs"]
mod line_step;
#[path = "../../../datum/geometry/src/surface_step.rs"]
mod surface_step;
#[path = "../../../datum/geometry/src/pattern_step.rs"]
mod pattern_step;

mod laws;

fn main() {}
