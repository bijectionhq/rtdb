#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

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

#[path = "../../../rust/crates/typed-model/src/query/spatial/spatial_w45_step.rs"]
mod spatial_w45_step;

mod laws;

fn main() {}
