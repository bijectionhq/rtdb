//! The nearest edges of an area to a position: the nearest that bounds it for certain, and the nearest that may be a cut.
//!
//! The port [`Edged`] promises nothing, and nothing is assumed of it: the answer says which distances it was told, and is no
//! farther than any of them. `verification/verus/shape_answers` mounts this file.

#![allow(unexpected_cfgs)]

use crate::float::least;

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, in_order, number, ordered_are_numbers};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whoever knows the edges.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Edged<E> {
    /// Whether the edge may be a cut, beyond which another part goes on.
    fn may_be_a_cut(&mut self, edge: usize) -> bool;

    /// The distance to the edge, or `best` where it is no nearer.
    fn measure(&mut self, edge: usize, best: f64) -> Result<f64, E>;
}

/// Two least distances, each the one that the search began with where no edge has a nearer one.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Nearest {
    /// Of the edges that bound the area for certain.
    pub(crate) boundary: f64,
    /// Of those that may be cuts.
    pub(crate) seam: f64,
    /// Of each edge, whether it may be a cut and the distance that was told.
    #[cfg(verus_keep_ghost)]
    told: Ghost<Seq<(bool, f64)>>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Nearest {
    pub closed spec fn told(self) -> Seq<(bool, f64)> { self.told@ }

    pub open spec fn of(self, cut: bool) -> f64 { if cut { self.seam } else { self.boundary } }

    /// The nearest of its kind is no farther than each edge whose distance is a number.
    pub open spec fn no_farther(self) -> bool {
        forall|i: int| 0 <= i < self.told().len() && number((#[trigger] self.told()[i]).1)
            ==> self.of(self.told()[i].0).ieee_le(self.told()[i].1)
    }

    /// Each of the two is `start` or the distance of an edge of its kind.
    pub open spec fn from_an_edge(self, start: f64) -> bool {
        forall|cut: bool| #[trigger] self.of(cut) == start || self.told().contains((cut, self.of(cut)))
    }
}

}

/// The nearest of `count` edges, by kind, where one is nearer than `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out matches Ok(nearest) ==> nearest.told().len() == count && nearest.no_farther() && nearest.from_an_edge(start),
))]
pub(crate) fn nearest_of<E, S: Edged<E>>(count: usize, start: f64, by: &mut S) -> Result<Nearest, E> {
    let mut nearest = Nearest {
        boundary: start,
        seam: start,
        #[cfg(verus_keep_ghost)]
        told: verus_exec_expr!(Ghost(Seq::empty())),
    };
    let mut edge: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant ieee(), edge <= count, nearest.told().len() == edge, nearest.no_farther(), nearest.from_an_edge(start),
        decreases count - edge,
    ))]
    while edge < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = nearest; }
        let cut = by.may_be_a_cut(edge);
        let best = if cut { nearest.seam } else { nearest.boundary };
        let distance = match by.measure(edge, best) { Ok(distance) => distance, Err(error) => return Err(error) };
        let less = least(best, distance);
        if cut {
            nearest.seam = less;
        } else {
            nearest.boundary = less;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            nearest.told@ = nearest.told@.push((cut, distance));
            let told = nearest.told();
            assert(told[edge as int] == (cut, distance));
            assert forall|i: int| 0 <= i < told.len() && number((#[trigger] told[i]).1)
                implies nearest.of(told[i].0).ieee_le(told[i].1) by {
                if i < edge {
                    assert(told[i] == was.told()[i]);
                    assert(was.of(told[i].0).ieee_le(told[i].1));
                    if told[i].0 == cut {
                        ordered_are_numbers(best, told[i].1);
                        in_order(less, best, told[i].1);
                    }
                }
            }
            assert forall|kind: bool| #[trigger] nearest.of(kind) == start || told.contains((kind, nearest.of(kind))) by {
                assert(was.of(kind) == start || was.told().contains((kind, was.of(kind))));
                if was.told().contains((kind, was.of(kind))) {
                    let i = choose|i: int| 0 <= i < was.told().len() && was.told()[i] == (kind, was.of(kind));
                    assert(told[i] == (kind, was.of(kind)));
                }
            }
        }
        edge += 1;
    }
    Ok(nearest)
}
