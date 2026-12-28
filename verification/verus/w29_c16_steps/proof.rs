#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_log;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::WriterEpoch, database::Version};
}

#[path = "../../../rust/crates/log/src/seat/owned.rs"]
mod owned;
pub mod seat {
    pub use crate::owned::HeadOwnedNow;
}

#[path = "../../../rust/crates/writer/src/pipeline/fresh/confirm_step.rs"]
pub mod confirm_step;
#[path = "../../../rust/crates/writer/src/pipeline/fresh/fresh_w29_step.rs"]
mod fresh_w29_step;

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
mod predicates {
    pub use crate::{matrix::Predicate as TopologyPredicate, places::Classification, reach::CoverPredicate};
}
#[path = "../../../rust/crates/geometry/src/spatial_read/selection.rs"]
mod selection;
#[path = "../../../rust/crates/geometry/src/spatial_read/spatial_read_w29_step.rs"]
mod spatial_read_w29_step;

#[path = "../../../rust/crates/erasure/src/passes/erasure/erasure_w29_step.rs"]
mod erasure_w29_step;
#[path = "../../../rust/crates/read-tiers/src/disk_cache/disk_cache_w29_step.rs"]
mod disk_cache_w29_step;
#[path = "../../../rust/crates/typed-memory/src/memory/memory_w29_step.rs"]
mod memory_w29_step;

mod laws;

fn main() {}
