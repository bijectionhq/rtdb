#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

extern crate self as rtdb_read;
pub mod query {
    pub use crate::spatial_w45_step::SpatialRelation;
}

#[path = "../../../rust/crates/adapter-api/src/typed/spatial_step.rs"]
mod spatial_step;

// The standalone harness supplies the variants of rtdb_geometry::predicates::TopologyPredicate.
// In place the same step returns the geometry kernel's predicate directly.
verus! {
#[derive(Clone, Copy)]
pub enum TopologyPredicate {
    Intersects,
    Equals,
    Disjoint,
    Covers,
    CoveredBy,
    Contains,
    Within,
    Touches,
    Crosses,
    Overlaps,
}
}

#[path = "../../../rust/crates/read/src/spatial/spatial_w45_step.rs"]
mod spatial_w45_step;

mod laws;

fn main() {}
