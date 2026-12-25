#![feature(proc_macro_hygiene)]

pub type Pos = [f64; 2];

#[path = "../../../rust/crates/geometry/src/bounds_generated.rs"]
mod bounds_generated;
pub const TOLERANCE: f64 = bounds_generated::GEOMETRY_TOLERANCE_DEGREES;

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/boxes.rs"]
mod boxes;
#[path = "../../../rust/crates/geometry/src/topology/poles.rs"]
mod poles;

mod laws;

fn main() {}
