#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/bounds_generated.rs"]
mod bounds_generated;
pub const TOLERANCE: f64 = bounds_generated::GEOMETRY_TOLERANCE_DEGREES;

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/boxes.rs"]
mod boxes;
#[path = "../../../rust/crates/geometry/src/predicates/places.rs"]
mod places;
#[path = "../../../rust/crates/geometry/src/predicates/reach.rs"]
mod reach;
#[path = "../../../rust/crates/geometry/src/predicates/answers.rs"]
mod answers;
#[path = "../../../rust/crates/geometry/src/predicates/edges.rs"]
mod edges;

mod laws;

fn main() {}
