//! Three-axis products shared by arc filters, planar seams, geodesic caps and spherical projection.

use crate::float::{lowered, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, less, more, product};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn successor(i: usize) -> usize {
    if i == 2 { 0 } else { (i + 1) as usize }
}

pub open spec fn predecessor(i: usize) -> usize {
    if i == 0 { 2 } else { (i - 1) as usize }
}

/// One component of the cross product, retaining both rounded products before subtraction.
pub open spec fn determinant(a: f64, b: f64, c: f64, d: f64, out: f64) -> bool {
    exists|ad: f64, bc: f64| #[trigger] product(a, d, ad) && #[trigger] product(b, c, bc)
        && less(ad, bc, out)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 3,
    ensures out == successor(i), out < 3,
))]
fn next_axis(i: usize) -> usize {
    if i == 2 { 0 } else { i + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 3,
    ensures out == predecessor(i), out < 3,
))]
fn previous_axis(i: usize) -> usize {
    if i == 0 { 2 } else { i - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 3,
    ensures out == (successor(i), predecessor(i)), out.0 < 3, out.1 < 3,
))]
fn cross_axes(i: usize) -> (usize, usize) {
    (next_axis(i), previous_axis(i))
}

/// This states the order of the machine operations, including the first rounded sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|x: f64, y: f64, z: f64, xy: f64|
        #[trigger] product(a@[0], b@[0], x) && #[trigger] product(a@[1], b@[1], y)
        && #[trigger] product(a@[2], b@[2], z) && #[trigger] more(x, y, xy)
        && more(xy, z, out),
))]
pub(crate) fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    let x = times(a[0], b[0]);
    let y = times(a[1], b[1]);
    let xy = raised(x, y);
    let z = times(a[2], b[2]);
    raised(xy, z)
}

#[allow(clippy::indexing_slicing, reason = "Both cyclic neighbours of a vector axis are below three.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), i < 3,
    ensures determinant(
        a@[successor(i) as int], a@[predecessor(i) as int],
        b@[successor(i) as int], b@[predecessor(i) as int], out,
    ),
))]
fn minor(a: [f64; 3], b: [f64; 3], i: usize) -> f64 {
    let (j, k) = cross_axes(i);
    lowered(times(a[j], b[k]), times(a[k], b[j]))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        determinant(a@[1], a@[2], b@[1], b@[2], out@[0]),
        determinant(a@[2], a@[0], b@[2], b@[0], out@[1]),
        determinant(a@[0], a@[1], b@[0], b@[1], out@[2]),
))]
pub(crate) fn cross(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [minor(a, b, 0), minor(a, b, 1), minor(a, b, 2)]
}
