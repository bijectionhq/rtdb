//! How a prepared shape reads an exact distance, and the margins that a search by cells allows for.
//!
//! `verification/verus/w35_c06_steps` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{least, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, more, number, product};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How much wider than its angle a search is, for the step from reduced to geodetic latitude.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const WIDER: f64 = 1.01;
/// The degrees that every search has beside its angle.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const LEAST: f64 = 1e-9;

/// How the exact distance to a prepared shape is read.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ExactRoute<T> {
    /// The reference segments were not retained, so both shapes are read as they are.
    Unretained,
    Points,
    Edges(T),
}

/// Two points need no segments, but only a shape that retained its segments answers by them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unretained <==> retained is None,
    out is Points <==> (retained is Some && points),
    out matches ExactRoute::Edges(segments) ==> retained == Some(segments) && !points,
))]
pub(super) fn exact_route<T>(retained: Option<T>, points: bool) -> ExactRoute<T> {
    match retained {
        None => ExactRoute::Unretained,
        Some(segments) => if points { ExactRoute::Points } else { ExactRoute::Edges(segments) },
    }
}

/// The degrees that a box is widened by for an angle of so many degrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|grown: f64| #[trigger] product(degrees, WIDER, grown) && #[trigger] more(grown, LEAST, out),
))]
pub(super) fn padded(degrees: f64) -> f64 {
    let grown = times(degrees, WIDER);
    #[cfg(verus_keep_ghost)]
    proof! { assert(product(degrees, WIDER, grown)); }
    raised(grown, LEAST)
}

/// How far a computed angle to an edge may be above the true one: by the rounding of the cell's edges, and by that of the
/// nearest place on the `arc`. The angles to the ends of the edge bound the latter by the arc itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|by: f64| #[trigger] more(edges, by, out) && (by == nearest || by == arc)
        && (number(nearest) ==> by.ieee_le(nearest)) && (number(arc) ==> by.ieee_le(arc)),
))]
pub(super) fn edge_rounding(edges: f64, nearest: f64, arc: f64) -> f64 {
    let by = least(nearest, arc);
    raised(edges, by)
}
