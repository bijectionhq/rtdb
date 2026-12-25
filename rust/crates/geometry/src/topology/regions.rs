//! Where a point lies in a polygon, a union of polygons and the region that a ring bounds, and which holes a polygon can have.
//!
//! The parity of the crossings from a reference direction tells on which side of a ring a point lies. All here follows from
//! those sides. `verification/verus/polygon_regions` mounts this file.

#![allow(unexpected_cfgs)]

use crate::float::{is_above, is_number};
#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee, number};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a point lies relative to a region.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Rel {
    Inside,
    Outside,
    Boundary,
}

pub(crate) struct RingInfo {
    pub polygon: usize,
    /// Whether the ring's left side contains each reference direction.
    pub left: [bool; 2],
    /// Whether the region the ring bounds lies on its left: a shell's area, or what a hole removes.
    pub region_left: bool,
    pub hole: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The point is on the left of the ring: the path from the reference changes the side once for each crossing.
pub open spec fn on_left(ring: RingInfo, k: int, flips: bool) -> bool { if flips { !ring.left@[k] } else { ring.left@[k] } }

/// The region that the ring bounds has the point.
pub open spec fn bounds(ring: RingInfo, k: int, flips: bool) -> bool {
    if ring.region_left { on_left(ring, k, flips) } else { !on_left(ring, k, flips) }
}

/// The polygon of these rings, its shell first, has the point: the shell's region has it, and no hole's has.
pub open spec fn fills(rings: Seq<RingInfo>, from: int, to: int, k: int, flips: Seq<bool>) -> bool {
    &&& from < to
    &&& bounds(rings[from], k, flips[from])
    &&& forall|hole: int| from < hole < to ==> !bounds(#[trigger] rings[hole], k, flips[hole])
}

pub open spec fn some(relations: Seq<Rel>, sought: Rel) -> bool {
    exists|i: int| 0 <= i < relations.len() && #[trigger] relations[i] == sought
}

/// The range is part of one of the others.
pub open spec fn within_one(ranges: Seq<(usize, usize)>, range: (usize, usize)) -> bool {
    exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).0 <= range.0 && range.1 <= ranges[i].1
}

/// Each range ends before the next one starts.
pub open spec fn apart(ranges: Seq<(usize, usize)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).1 < (#[trigger] ranges[j]).0
}

/// Some range that was given starts here, and some range ends there. Nothing is added at the ends.
pub open spec fn ends_given(ranges: Seq<(usize, usize)>, merged: (usize, usize)) -> bool {
    &&& merged.0 <= merged.1
    &&& exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).0 == merged.0
    &&& exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).1 == merged.1
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RingInfo {
    /// Whether the polygon's interior lies left of the ring's edges: a hole takes its own region away.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if self.hole { !self.region_left } else { self.region_left })))]
    pub(crate) fn interior_left(&self) -> bool { self.region_left != self.hole }

    /// Whether the ring's region contains a point whose crossing parity from reference `k` is `flips`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires k < 2, ensures out == bounds(*self, k as int, flips)))]
    pub(crate) fn region(&self, k: usize, flips: bool) -> bool { (self.left[k] != flips) == self.region_left }
}

/// Where a point lies in the polygon of `rings[from..to]`, its shell first, when `on` tells whether an edge of it holds the
/// point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= to <= rings@.len(), flips@.len() == rings@.len(), k < 2,
    ensures
        (out is Boundary) == on,
        (out is Inside) == (!on && fills(rings@, from as int, to as int, k as int, flips@)),
))]
pub(crate) fn polygon_relation(rings: &[RingInfo], from: usize, to: usize, k: usize, flips: &[bool], on: bool) -> Rel {
    if on {
        return Rel::Boundary;
    }
    if from >= to || !rings[from].region(k, flips[from]) {
        return Rel::Outside;
    }
    let mut hole = from + 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from < hole <= to <= rings@.len(), flips@.len() == rings@.len(), k < 2,
            forall|h: int| from < h < hole ==> !bounds(#[trigger] rings@[h], k as int, flips@[h]),
        decreases to - hole,
    ))]
    while hole < to {
        if rings[hole].region(k, flips[hole]) {
            return Rel::Outside;
        }
        hole += 1;
    }
    Rel::Inside
}

/// Where a point lies in the union of regions: inside one of them, else on the boundary of one, else outside all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Inside) == some(relations@, Rel::Inside),
        (out is Boundary) == (!some(relations@, Rel::Inside) && some(relations@, Rel::Boundary)),
))]
pub(crate) fn union_relation(relations: &[Rel]) -> Rel {
    let mut out = Rel::Outside;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= relations@.len(), !(out is Inside),
            forall|j: int| 0 <= j < i ==> !(#[trigger] relations@[j] is Inside) && (relations@[j] is Boundary ==> out is Boundary),
            out is Boundary ==> some(relations@, Rel::Boundary),
        decreases relations@.len() - i,
    ))]
    while i < relations.len() {
        match relations[i] {
            Rel::Inside => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(relations@[i as int] == Rel::Inside); }
                return Rel::Inside;
            }
            Rel::Boundary => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(relations@[i as int] == Rel::Boundary); }
                out = Rel::Boundary;
            }
            Rel::Outside => {}
        }
        i += 1;
    }
    out
}

/// Whether a polygon other than `own` has the point inside.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exists|i: int| 0 <= i < relations@.len() && i != own && #[trigger] relations@[i] == Rel::Inside),
))]
pub(crate) fn inside_other(relations: &[Rel], own: usize) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= relations@.len(),
            forall|j: int| 0 <= j < i && j != own ==> !(#[trigger] relations@[j] is Inside),
        decreases relations@.len() - i,
    ))]
    while i < relations.len() {
        if i != own && matches!(relations[i], Rel::Inside) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(relations@[i as int] == Rel::Inside); }
            return true;
        }
        i += 1;
    }
    false
}

/// Where a point lies in the region on one side of a ring, from where it lies relative to the ring's left side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Boundary) == (side is Boundary),
        (out is Inside) == (if left { side is Inside } else { side is Outside }),
))]
pub(crate) fn region_relation(side: Rel, left: bool) -> Rel {
    match side {
        Rel::Boundary => Rel::Boundary,
        Rel::Inside => if left { Rel::Inside } else { Rel::Outside },
        Rel::Outside => if left { Rel::Outside } else { Rel::Inside },
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Span `i` starts at a number, rises from its start to its end, and starts above the end of the one before it.
pub open spec fn rises(fractions: Seq<f64>, spans: Seq<(usize, usize)>, i: int) -> bool {
    &&& number(fractions[spans[i].0 as int])
    &&& spans[i].0 < spans[i].1 ==> above(fractions[spans[i].1 as int], fractions[spans[i].0 as int])
    &&& i > 0 ==> above(fractions[spans[i].0 as int], fractions[spans[i - 1].1 as int])
}

/// The places of each span are among the first `count`, the start not after the end.
pub open spec fn spans_of(spans: Seq<(usize, usize)>, count: int) -> bool {
    forall|i: int| 0 <= i < spans.len() ==> (#[trigger] spans[i]).0 <= spans[i].1 < count
}

}

/// Whether the fractions at which spans start and end tell them apart: each is a number, each span rises, and each starts above
/// the end of the one before it. Rounding can put two places at one fraction, and a fraction of two directions that rounding does not tell apart is NaN.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), spans_of(spans@, fractions@.len() as int),
    ensures out == (forall|i: int| 0 <= i < spans@.len() ==> #[trigger] rises(fractions@, spans@, i)),
))]
pub(crate) fn rising(fractions: &[f64], spans: &[(usize, usize)]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(), i <= spans@.len(), spans_of(spans@, fractions@.len() as int),
            forall|p: int| 0 <= p < i ==> #[trigger] rises(fractions@, spans@, p),
        decreases spans@.len() - i,
    ))]
    while i < spans.len() {
        let (from, to) = spans[i];
        #[cfg(verus_keep_ghost)]
        proof! { assert(spans@[i as int] == (from, to)); }
        if !is_number(fractions[from]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!rises(fractions@, spans@, i as int)); }
            return false;
        }
        if from < to && !is_above(fractions[to], fractions[from]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!rises(fractions@, spans@, i as int)); }
            return false;
        }
        if i > 0 {
            let before = spans[i - 1].1;
            #[cfg(verus_keep_ghost)]
            proof! { assert(spans@[i - 1].1 == before && before < fractions@.len()); }
            if !is_above(fractions[from], fractions[before]) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!rises(fractions@, spans@, i as int)); }
                return false;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(rises(fractions@, spans@, i as int)); }
        i += 1;
    }
    true
}

/// Merges ranges that come in the order of their starts: two that have a common number become one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|i: int| 0 <= i < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= ranges@[i].1,
        forall|i: int, j: int| 0 <= i < j < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= (#[trigger] ranges@[j]).0,
    ensures
        apart(out@),
        forall|i: int| 0 <= i < ranges@.len() ==> within_one(out@, #[trigger] ranges@[i]),
        forall|i: int| 0 <= i < out@.len() ==> ends_given(ranges@, #[trigger] out@[i]),
))]
pub(crate) fn merged(ranges: &[(usize, usize)]) -> Vec<(usize, usize)> {
    let mut out: Vec<(usize, usize)> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= ranges@.len(), apart(out@),
            forall|i: int| 0 <= i < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= ranges@[i].1,
            forall|i: int, j: int| 0 <= i < j < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= (#[trigger] ranges@[j]).0,
            forall|i: int| 0 <= i < next ==> within_one(out@, #[trigger] ranges@[i]),
            forall|i: int| 0 <= i < out@.len() ==> ends_given(ranges@, #[trigger] out@[i]),
            forall|i: int, j: int| 0 <= i < out@.len() && next <= j < ranges@.len() ==> (#[trigger] out@[i]).0 <= (#[trigger] ranges@[j]).0,
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let (from, to) = ranges[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        let last = out.len();
        if last > 0 && from <= out[last - 1].1 {
            let (start, end) = out[last - 1];
            let longer = if to > end { to } else { end };
            let _ = out.pop();
            out.push((start, longer));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(out@.len() == before.len());
                assert forall|i: int| 0 <= i < out@.len() - 1 implies #[trigger] out@[i] == before[i] by {}
                assert(before[last - 1] == (start, end));
                assert(ends_given(ranges@, before[last - 1]));
                assert(ranges@[next as int] == (from, to));
                assert(ends_given(ranges@, out@[last - 1]));
                assert forall|i: int| 0 <= i <= next implies within_one(out@, #[trigger] ranges@[i]) by {
                    if i < next {
                        let k = choose|k: int| 0 <= k < before.len()
                            && (#[trigger] before[k]).0 <= ranges@[i].0 && ranges@[i].1 <= before[k].1;
                        assert(out@[k].0 <= ranges@[i].0 && ranges@[i].1 <= out@[k].1);
                    } else {
                        assert(out@[last - 1].0 <= from && to <= out@[last - 1].1);
                    }
                }
            }
        } else {
            out.push((from, to));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(out@ =~= before.push((from, to)));
                assert(ranges@[next as int] == (from, to));
                assert forall|i: int, j: int| 0 <= i < j < out@.len() implies (#[trigger] out@[i]).1 < (#[trigger] out@[j]).0 by {
                    if j == before.len() && i < before.len() - 1 {
                        assert(before[i].1 < before[before.len() - 1].0);
                        assert(ends_given(ranges@, before[before.len() - 1]));
                    }
                }
                assert forall|i: int| 0 <= i < out@.len() implies ends_given(ranges@, #[trigger] out@[i]) by {
                    if i < before.len() { assert(ends_given(ranges@, before[i])); }
                }
                assert forall|i: int| 0 <= i <= next implies within_one(out@, #[trigger] ranges@[i]) by {
                    if i < next {
                        let k = choose|k: int| 0 <= k < before.len()
                            && (#[trigger] before[k]).0 <= ranges@[i].0 && ranges@[i].1 <= before[k].1;
                        assert(out@[k] == before[k]);
                    } else {
                        assert(out@[before.len() as int] == (from, to));
                    }
                }
            }
        }
        next += 1;
    }
    out
}

#[cfg(not(verus_keep_ghost))]
pub(crate) trait Rings {}
#[cfg(not(verus_keep_ghost))]
impl<T> Rings for T {}

#[cfg(verus_keep_ghost)]
verus! {

/// What is true of the rings of one polygon. Ring 0 is the shell.
pub(crate) trait Rings {
    /// The boundaries of two rings have a common point.
    spec fn touch(&self, i: int, j: int) -> bool;
    /// Where ring i starts, the region of ring j is, off its boundary.
    spec fn starts_in(&self, i: int, j: int) -> bool;
    /// Where ring i starts, the region of ring j is not, nor its boundary.
    spec fn starts_out(&self, i: int, j: int) -> bool;
}

/// The hole lies in the shell and doesn't touch it.
pub open spec fn cuts_the_shell<R: Rings>(rings: R, hole: int) -> bool {
    !rings.touch(0, hole) && rings.starts_in(hole, 0) && rings.starts_out(0, hole)
}

/// Two holes have no common point.
pub open spec fn holes_apart<R: Rings>(rings: R, i: int, j: int) -> bool {
    !rings.touch(j, i) && rings.starts_out(i, j) && rings.starts_out(j, i)
}

pub open spec fn same_rings<R: Rings>(a: R, b: R) -> bool {
    forall|i: int, j: int| {
        &&& #[trigger] a.touch(i, j) == b.touch(i, j)
        &&& #[trigger] a.starts_in(i, j) == b.starts_in(i, j)
        &&& #[trigger] a.starts_out(i, j) == b.starts_out(i, j)
    }
}

}

/// How two rings lie, or what has to be asked to know it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lie {
    Told(bool),
    /// Where the first ring starts in the region of the other.
    AskFirst,
    /// Where the other ring starts in the region of the first.
    AskOther,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first ring lies in the region of the other, or off it where not `inside`, and the other one off that of the first.
pub open spec fn lie(touch: bool, first: Rel, other: Rel, inside: bool) -> bool {
    !touch && other is Outside && if inside { first is Inside } else { first is Outside }
}

/// The relation is the one that was told, or none was told yet.
pub open spec fn fits(told: Option<Rel>, relation: Rel) -> bool { told matches Some(known) ==> known == relation }

}

/// Whether two rings lie apart, or the first one `inside` the other, from whether they touch and from where each starts in
/// the region of the other. It tells as soon as nothing that is still unknown can change the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Lie::Told(so) ==> forall|f: Rel, o: Rel| #[trigger] fits(first, f) && #[trigger] fits(other, o) ==> so == lie(touch, f, o, inside),
        out is AskFirst ==> first is None,
        out is AskOther ==> first is Some && other is None,
))]
pub(crate) fn lying(touch: bool, first: Option<Rel>, other: Option<Rel>, inside: bool) -> Lie {
    if touch {
        return Lie::Told(false);
    }
    let Some(start) = first else { return Lie::AskFirst };
    let as_sought = match start {
        Rel::Inside => inside,
        Rel::Outside => !inside,
        Rel::Boundary => false,
    };
    if !as_sought {
        return Lie::Told(false);
    }
    match other {
        None => Lie::AskOther,
        Some(Rel::Outside) => Lie::Told(true),
        Some(_) => Lie::Told(false),
    }
}

/// Tells how the rings of one polygon lie.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait ComparesRings<E>: Rings {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures same_rings(*old(self), *final(self)), out matches Ok(sound) ==> sound == cuts_the_shell(*old(self), hole as int),
    ))]
    fn lies_in_the_shell(&mut self, hole: usize) -> Result<bool, E>;

    /// Whether two holes can have a common point: the holes for which this says no have none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            same_rings(*old(self), *final(self)),
            out matches Ok(near) ==> (!near ==> holes_apart(*old(self), i as int, j as int)),
    ))]
    fn near(&mut self, i: usize, j: usize) -> Result<bool, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures same_rings(*old(self), *final(self)), out matches Ok(apart) ==> apart == holes_apart(*old(self), i as int, j as int),
    ))]
    fn are_apart(&mut self, i: usize, j: usize) -> Result<bool, E>;
}

/// Why rings don't form a polygon.
pub(crate) enum Defect {
    Shell,
    Holes,
}

/// What keeps `count` rings, the shell first, from forming a polygon: each hole lies in the shell, and no two holes have a
/// common point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same_rings(*old(rings), *final(rings)),
        out matches Ok(None) ==> forall|i: int| 1 <= i < count ==> #[trigger] cuts_the_shell(*old(rings), i),
        out matches Ok(None) ==> forall|i: int, j: int| 1 <= j < i < count ==> #[trigger] holes_apart(*old(rings), i, j),
        out matches Ok(Some(Defect::Shell)) ==> exists|i: int| 1 <= i < count && !#[trigger] cuts_the_shell(*old(rings), i),
        out matches Ok(Some(Defect::Holes)) ==> exists|i: int, j: int| 1 <= j < i < count && !#[trigger] holes_apart(*old(rings), i, j),
))]
pub(crate) fn defect<E, R: ComparesRings<E>>(count: usize, rings: &mut R) -> Result<Option<Defect>, E> {
    let mut i: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i, i <= count || i == 1, same_rings(*old(rings), *rings),
            forall|h: int| 1 <= h < i ==> #[trigger] cuts_the_shell(*old(rings), h),
            forall|h: int, g: int| 1 <= g < h < i ==> #[trigger] holes_apart(*old(rings), h, g),
        decreases count - i,
    ))]
    while i < count {
        #[cfg(verus_keep_ghost)]
        proof! { assert(cuts_the_shell(*old(rings), i as int) == cuts_the_shell(*rings, i as int)); }
        if !rings.lies_in_the_shell(i)? {
            return Ok(Some(Defect::Shell));
        }
        let mut j: usize = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= j <= i, i < count, same_rings(*old(rings), *rings),
                forall|g: int| 1 <= g < j ==> #[trigger] holes_apart(*old(rings), i as int, g),
            decreases i - j,
        ))]
        while j < i {
            #[cfg(verus_keep_ghost)]
            proof! { assert(holes_apart(*old(rings), i as int, j as int) == holes_apart(*rings, i as int, j as int)); }
            if rings.near(i, j)? {
                #[cfg(verus_keep_ghost)]
                proof! { assert(holes_apart(*old(rings), i as int, j as int) == holes_apart(*rings, i as int, j as int)); }
                if !rings.are_apart(i, j)? {
                    return Ok(Some(Defect::Holes));
                }
            }
            j += 1;
        }
        i += 1;
    }
    Ok(None)
}
