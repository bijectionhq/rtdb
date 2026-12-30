#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
mod time_unit;
mod logical { pub use crate::time_unit::TimeUnit; }
#[path = "../../../rust/crates/storage-encoding/src/held.rs"]
mod held;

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
#[path = "../../../datum/geometry/src/predicates/prepared/prepared_step.rs"]
mod prepared_step;
mod predicates {
    pub use crate::{matrix::Predicate as TopologyPredicate, places::Classification, reach::CoverPredicate};
}
#[path = "../../../datum/geometry/src/spatial_read/selection.rs"]
mod selection;
#[path = "../../../datum/geometry/src/spatial_read/spatial_read_step.rs"]
mod spatial_read_step;
#[path = "../../../datum/geometry/src/utm/utm_step.rs"]
mod utm_step;
#[path = "../../../rust/crates/storage-encoding/src/value/opened/opened_step.rs"]
mod opened_step;
#[path = "../../../rust/crates/unit-contract/src/error/error_step.rs"]
mod error_step;
#[path = "../../../rust/crates/engine/src/node_assembly/node_assembly_step.rs"]
mod node_assembly_step;
#[path = "../../../rust/crates/resolve/src/resolver/mutation_plans/mutation_plans_step.rs"]
mod mutation_plans_step;

mod laws;

fn main() {}
