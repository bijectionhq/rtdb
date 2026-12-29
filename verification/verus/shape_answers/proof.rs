#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/bounds_generated.rs"]
mod bounds_generated;
pub const TOLERANCE: f64 = 1e-10;
const _: () = assert!(TOLERANCE.to_bits() == bounds_generated::GEOMETRY_TOLERANCE_DEGREES.to_bits());

#[path = "../../../datum/geometry/src/float.rs"]
mod float;
#[path = "../../../datum/geometry/src/boxes.rs"]
mod boxes;
#[path = "../../../datum/geometry/src/predicates/places.rs"]
mod places;
#[path = "../../../datum/geometry/src/predicates/reach.rs"]
mod reach;
#[path = "../../../datum/geometry/src/predicates/answers.rs"]
mod answers;

mod laws;

fn main() {}
