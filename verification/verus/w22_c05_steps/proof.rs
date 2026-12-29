#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;
#[path = "../../../rust/crates/schema/src/vector.rs"]
mod vector;

#[path = "../../../rust/crates/read/src/distance.rs"]
mod distance;
#[path = "../../../rust/crates/read/src/query/answer_admission.rs"]
mod admission;
#[path = "../../../rust/crates/read/src/query/spatial_join/spatial_join_step.rs"]
mod spatial_join_step;
#[path = "../../../rust/crates/gc/src/unrooted_step.rs"]
mod unrooted_step;
#[path = "../../../rust/crates/query/src/judge/bounds/movement.rs"]
mod movement;
#[path = "../../../rust/crates/identity/src/operator/operator_step.rs"]
mod operator_step;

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
#[path = "../../../datum/geometry/src/regions.rs"]
mod regions;
#[path = "../../../datum/geometry/src/topology/matrix.rs"]
mod matrix;
#[path = "../../../datum/geometry/src/predicates/predicates_step.rs"]
mod predicates_step;
mod predicates {
    pub use crate::{matrix::Predicate as TopologyPredicate, places::Classification, reach::CoverPredicate};
}
#[path = "../../../datum/geometry/src/spatial_read/selection.rs"]
mod selection;
#[path = "../../../datum/geometry/src/spatial_read/spatial_read_step.rs"]
mod spatial_read_step;

mod laws;

fn main() {}
