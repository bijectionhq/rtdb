#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/bounds_generated.rs"]
mod bounds_generated;
pub const TOLERANCE: f64 = 1e-10;
const _: () = assert!(TOLERANCE.to_bits() == bounds_generated::GEOMETRY_TOLERANCE_DEGREES.to_bits());

#[path = "../../../datum/geometry/src/float.rs"]
mod float;
#[path = "../../../datum/geometry/src/boxes.rs"]
mod boxes;
#[path = "../../../datum/geometry/src/arcs/owners.rs"]
mod owners;
#[path = "../../../datum/geometry/src/spatial_tree/nodes.rs"]
mod nodes;
#[path = "../../../datum/geometry/src/spatial_tree/frontier.rs"]
mod frontier;
#[path = "../../../datum/geometry/src/spatial_tree/nearest.rs"]
mod nearest;
#[path = "../../../datum/geometry/src/spatial_tree/tiles.rs"]
mod tiles;
#[path = "../../../datum/geometry/src/spatial_tree/walks.rs"]
mod walks;
#[path = "../../../datum/geometry/src/predicates/places.rs"]
mod places;

mod laws;

fn main() {}
