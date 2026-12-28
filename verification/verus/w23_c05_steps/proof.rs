#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
mod time_unit;
mod logical { pub use crate::time_unit::TimeUnit; }
#[path = "../../../rust/crates/storage-encoding/src/held.rs"]
mod held;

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
#[path = "../../../rust/crates/geometry/src/predicates/predicates_step.rs"]
mod predicates_step;
#[path = "../../../rust/crates/geometry/src/predicates/prepared/prepared_step.rs"]
mod prepared_step;
mod predicates {
    pub use crate::{matrix::Predicate as TopologyPredicate, places::Classification, reach::CoverPredicate};
}
#[path = "../../../rust/crates/geometry/src/spatial_read/selection.rs"]
mod selection;
#[path = "../../../rust/crates/geometry/src/spatial_read/spatial_read_step.rs"]
mod spatial_read_step;
#[path = "../../../rust/crates/geometry/src/utm/utm_step.rs"]
mod utm_step;
#[path = "../../../rust/crates/storage-encoding/src/value/opened/opened_step.rs"]
mod opened_step;
#[path = "../../../rust/crates/blob/src/error/error_step.rs"]
mod error_step;
#[path = "../../../rust/crates/engine/src/node_assembly/node_assembly_step.rs"]
mod node_assembly_step;
#[path = "../../../rust/crates/resolve/src/resolver/mutation_plans/mutation_plans_step.rs"]
mod mutation_plans_step;

mod laws;

fn main() {}
