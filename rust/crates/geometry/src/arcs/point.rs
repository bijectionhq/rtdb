//! A direction as the predicates on arcs take it, and the closed chain that a list of vertices is.
//!
//! The exact coordinates are of any type `X`, so the proof rests on no arithmetic: a vertex has none of them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::signs::Chains;
#[cfg(verus_keep_ghost)]
use super::signs::Listed;

/// A direction from the centre of the auxiliary sphere, of any positive length.
pub type Vector = [f64; 3];

/// The ordered directions of a ring, with the closing arc implicit.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct VertexChain<'a>(pub(crate) &'a [Vector]);

/// A direction: an admitted binary64 vertex, or an exact construction from
/// vertices (an arc crossing, a sample inside a cell). Its binary64
/// approximation filters predicates.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Point<X> {
    pub(super) approx: Vector,
    pub(super) exact: Option<Box<[X; 3]>>,
    /// Whether `approx` is within an ulp of every exact coordinate, so the
    /// filter's error bound holds.
    pub(super) filtered: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<X> Point<X> {
    /// The point that is the vertex `v` and nothing else.
    pub(crate) closed spec fn at(v: Vector) -> Self { Point { approx: v, exact: None, filtered: true } }
}

impl<'a, X> Listed<Point<X>> for VertexChain<'a> {
    open spec fn chain(&self) -> Seq<Point<X>> {
        Seq::new(self.0@.len(), |i: int| Point::at(self.0@[i]))
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<X> Point<X> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::at(v)))]
    pub(crate) fn vertex(v: Vector) -> Self { Self { approx: v, exact: None, filtered: true } }
}

// The contracts of both functions are those of `Chains`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, X> Chains<Point<X>> for VertexChain<'a> {
    fn count(&self) -> usize { self.0.len() }

    fn corner(&self, i: usize) -> Point<X> { Point::vertex(self.0[i]) }
}
