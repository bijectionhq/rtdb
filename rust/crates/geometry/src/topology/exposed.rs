//! Which pieces of the edges of several geometries are on the boundary of their union.
//!
//! A piece shows once, however many edges run along it, and not where areas lie on both sides of it or around it.
//! `verification/verus/exposed_pieces` mounts this file.

#![allow(unexpected_cfgs)]

use super::regions::Rel;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Another edge that runs along the piece.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(super) struct Beside {
    /// It draws the same piece, before this edge does.
    pub drawn: bool,
    /// Whether its area lies on the left of the piece, if it bounds one.
    pub inside_left: Option<bool>,
}

/// What the edges along a piece tell about it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(super) struct Sides {
    pub left: bool,
    pub right: bool,
    pub drawn: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An area lies on this side: the edge's own, or that of an edge beside it.
pub(super) open spec fn has_area(own: Option<bool>, seen: Seq<Beside>, left: bool) -> bool {
    own == Some(left) || exists|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).inside_left == Some(left)
}

pub(super) open spec fn drawn_before(seen: Seq<Beside>) -> bool { exists|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).drawn }

pub(super) open spec fn tells(sides: Sides, own: Option<bool>, seen: Seq<Beside>) -> bool {
    &&& sides.left == has_area(own, seen, true)
    &&& sides.right == has_area(own, seen, false)
    &&& sides.drawn == drawn_before(seen)
}

proof fn one_more(own: Option<bool>, seen: Seq<Beside>, other: Beside)
    ensures
        forall|left: bool| #[trigger] has_area(own, seen.push(other), left) == (has_area(own, seen, left) || other.inside_left == Some(left)),
        drawn_before(seen.push(other)) == (drawn_before(seen) || other.drawn),
{
    let all = seen.push(other);
    assert(all[seen.len() as int] == other);
    assert forall|i: int| 0 <= i < seen.len() implies #[trigger] all[i] == seen[i] by {}
    assert forall|left: bool| #[trigger] has_area(own, all, left) == (has_area(own, seen, left) || other.inside_left == Some(left)) by {
        if has_area(own, seen, left) && own != Some(left) {
            let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).inside_left == Some(left);
            assert(all[i].inside_left == Some(left));
        }
        if has_area(own, all, left) && own != Some(left) {
            let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).inside_left == Some(left);
            if i < seen.len() { assert(seen[i].inside_left == Some(left)); }
        }
    }
    if drawn_before(seen) {
        let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).drawn;
        assert(all[i].drawn);
    }
    if drawn_before(all) {
        let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).drawn;
        if i < seen.len() { assert(seen[i].drawn); }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Sides {
    /// What an edge tells alone, `own` being whether its area lies on its left, if it bounds one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures tells(out, own, Seq::empty())))]
    pub(super) fn new(own: Option<bool>) -> Self {
        Self { left: matches!(own, Some(true)), right: matches!(own, Some(false)), drawn: false }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|own: Option<bool>, seen: Seq<Beside>| tells(self, own, seen) ==> #[trigger] tells(out, own, seen.push(other)),
    ))]
    pub(super) fn with(self, other: Beside) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|own: Option<bool>, seen: Seq<Beside>| #[trigger] tells(self, own, seen) implies {
                &&& has_area(own, seen.push(other), true) == (self.left || other.inside_left == Some(true))
                &&& has_area(own, seen.push(other), false) == (self.right || other.inside_left == Some(false))
                &&& drawn_before(seen.push(other)) == (self.drawn || other.drawn)
            } by { one_more(own, seen, other); }
        }
        Self {
            left: self.left || matches!(other.inside_left, Some(true)),
            right: self.right || matches!(other.inside_left, Some(false)),
            drawn: self.drawn || other.drawn,
        }
    }

    /// Whether the piece can be on the boundary: no edge drew it before, and no two areas meet along it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|own: Option<bool>, seen: Seq<Beside>| #[trigger] tells(*self, own, seen)
            ==> out == (!drawn_before(seen) && !(has_area(own, seen, true) && has_area(own, seen, false))),
    ))]
    pub(super) fn may_show(&self) -> bool { !(self.drawn || self.left && self.right) }
}

/// Whether the areas hide a piece that lies there: inside one always, and on the boundary of one unless the piece bounds an area
/// itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match place {
    Rel::Inside => true,
    Rel::Boundary => !bounds_an_area,
    Rel::Outside => false,
}))]
pub(super) fn is_hidden(place: Rel, bounds_an_area: bool) -> bool {
    matches!(place, Rel::Inside) || matches!(place, Rel::Boundary) && !bounds_an_area
}
