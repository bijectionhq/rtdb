#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/bounds_generated.rs"]
mod bounds_generated;
pub const TOLERANCE: f64 = 1e-10;
const _: () = assert!(TOLERANCE.to_bits() == bounds_generated::GEOMETRY_TOLERANCE_DEGREES.to_bits());

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/boxes.rs"]
mod boxes;
#[path = "../../../rust/crates/geometry/src/predicates/places.rs"]
mod places;
#[path = "../../../rust/crates/geometry/src/predicates/reach.rs"]
mod reach;
#[path = "../../../rust/crates/geometry/src/topology/regions.rs"]
mod regions;
#[path = "../../../rust/crates/geometry/src/topology/matrix.rs"]
mod matrix;
mod predicates {
    pub use crate::{matrix::Predicate as TopologyPredicate, places::Classification, reach::CoverPredicate};
}
#[path = "../../../rust/crates/geometry/src/spatial_read/selection.rs"]
mod selection;

mod laws;

fn main() {}
