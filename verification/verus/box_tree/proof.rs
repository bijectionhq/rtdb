#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/bounds_generated.rs"]
mod bounds_generated;
pub const TOLERANCE: f64 = 1e-10;
const _: () = assert!(TOLERANCE.to_bits() == bounds_generated::GEOMETRY_TOLERANCE_DEGREES.to_bits());

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/boxes.rs"]
mod boxes;
#[path = "../../../rust/crates/geometry/src/arcs/owners.rs"]
mod owners;
#[path = "../../../rust/crates/geometry/src/spatial_tree/nodes.rs"]
mod nodes;
#[path = "../../../rust/crates/geometry/src/spatial_tree/frontier.rs"]
mod frontier;
#[path = "../../../rust/crates/geometry/src/spatial_tree/nearest.rs"]
mod nearest;
#[path = "../../../rust/crates/geometry/src/spatial_tree/tiles.rs"]
mod tiles;
#[path = "../../../rust/crates/geometry/src/spatial_tree/walks.rs"]
mod walks;
#[path = "../../../rust/crates/geometry/src/predicates/places.rs"]
mod places;

mod laws;

fn main() {}
