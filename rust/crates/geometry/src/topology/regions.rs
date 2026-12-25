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

pub struct RingInfo {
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
pub closed spec fn within_one(ranges: Seq<(usize, usize)>, range: (usize, usize)) -> bool {
    exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).0 <= range.0 && range.1 <= ranges[i].1
}

/// Each range ends before the next one starts.
pub open spec fn apart(ranges: Seq<(usize, usize)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).1 < (#[trigger] ranges[j]).0
}

/// Some range that was given starts here, and some range ends there. Nothing is added at the ends.
pub closed spec fn ends_given(ranges: Seq<(usize, usize)>, merged: (usize, usize)) -> bool {
    &&& merged.0 <= merged.1
    &&& exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).0 == merged.0
    &&& exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).1 == merged.1
}

#[verifier::opaque]
spec fn ranges_sorted(ranges: Seq<(usize, usize)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).0 <= (#[trigger] ranges[j]).0
}

proof fn ranges_sorted_at(ranges: Seq<(usize, usize)>, i: int, j: int)
    requires ranges_sorted(ranges), 0 <= i < j < ranges.len(),
    ensures ranges[i].0 <= ranges[j].0,
{
    reveal(ranges_sorted);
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
            !on, from < hole <= to <= rings@.len(), flips@.len() == rings@.len(), k < 2,
            bounds(rings@[from as int], k as int, flips@[from as int]),
            forall|h: int| from < h < hole ==> !bounds(#[trigger] rings@[h], k as int, flips@[h]),
        decreases to - hole,
    ))]
    while hole < to {
        if rings[hole].region(k, flips[hole]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bounds(rings@[hole as int], k as int, flips@[hole as int])); }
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
    #[cfg(verus_keep_ghost)]
    proof! { reveal(ranges_sorted); }
    let mut out: Vec<(usize, usize)> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= ranges@.len(), apart(out@), ranges_sorted(ranges@),
            forall|i: int| 0 <= i < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= ranges@[i].1,
            forall|i: int| 0 <= i < next ==> within_one(out@, #[trigger] ranges@[i]),
            forall|i: int| 0 <= i < out@.len() ==> ends_given(ranges@, #[trigger] out@[i]),
            out@.len() > 0 && next < ranges@.len() ==> out@.last().0 <= ranges@[next as int].0,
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
                assert(out@[last - 1] == (start, longer));
                assert(ends_given(ranges@, before[last - 1]));
                assert(ranges@[next as int] == (from, to));
                assert(ends_given(ranges@, out@[last - 1]));
                if next + 1 < ranges@.len() {
                    ranges_sorted_at(ranges@, next as int, next + 1);
                }
                assert forall|i: int, j: int| 0 <= i < j < out@.len() implies (#[trigger] out@[i]).1 < (#[trigger] out@[j]).0 by {
                    assert(before[i].1 < before[j].0);
                }
                assert forall|i: int| 0 <= i < out@.len() implies ends_given(ranges@, #[trigger] out@[i]) by {
                    if i < last - 1 { assert(ends_given(ranges@, before[i])); }
                }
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
                if next + 1 < ranges@.len() {
                    ranges_sorted_at(ranges@, next as int, next + 1);
                }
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

/// Why rings don't form a polygon.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Defect {
    Shell,
    Holes,
}

/// What a polygon defect check asks next, or the defect it has decided.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RingCheck {
    InShell(usize),
    Near(usize, usize),
    Apart(usize, usize),
    Done(Option<Defect>),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum CheckPhase {
    Shell,
    Near,
    Apart,
    Found(Defect),
    Clean,
}

/// Steps through the holes of a polygon (ring 0 is the shell): each hole lies in the shell, and no two holes have a common point.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PolygonCheck {
    count: usize,
    i: usize,
    j: usize,
    phase: CheckPhase,
}

#[cfg(verus_keep_ghost)]
verus! {

impl PolygonCheck {
    pub closed spec fn count(self) -> int { self.count as int }

    pub closed spec fn valid(self) -> bool {
        match self.phase {
            CheckPhase::Shell => 1 <= self.i < self.count && self.j == 1,
            CheckPhase::Near | CheckPhase::Apart => 1 <= self.j < self.i < self.count,
            CheckPhase::Found(Defect::Shell) => 1 <= self.i < self.count,
            CheckPhase::Found(Defect::Holes) => 1 <= self.j < self.i < self.count,
            CheckPhase::Clean => self.count <= 1 || self.i == self.count,
        }
    }

    pub closed spec fn ask(self) -> RingCheck {
        match self.phase {
            CheckPhase::Shell => RingCheck::InShell(self.i),
            CheckPhase::Near => RingCheck::Near(self.i, self.j),
            CheckPhase::Apart => RingCheck::Apart(self.i, self.j),
            CheckPhase::Found(defect) => RingCheck::Done(Some(defect)),
            CheckPhase::Clean => RingCheck::Done(None),
        }
    }

    pub closed spec fn shell_checked(self, hole: int) -> bool {
        1 <= hole && match self.phase {
            CheckPhase::Shell | CheckPhase::Found(Defect::Shell) => hole < self.i,
            CheckPhase::Near | CheckPhase::Apart | CheckPhase::Found(Defect::Holes) => hole <= self.i,
            CheckPhase::Clean => hole < self.count,
        }
    }

    pub closed spec fn pair_checked(self, h: int, g: int) -> bool {
        1 <= g < h && match self.phase {
            CheckPhase::Shell | CheckPhase::Found(Defect::Shell) => h < self.i,
            CheckPhase::Near | CheckPhase::Apart | CheckPhase::Found(Defect::Holes) =>
                h < self.i || (h == self.i && g < self.j),
            CheckPhase::Clean => h < self.count,
        }
    }

    pub closed spec fn remaining(self) -> nat {
        match self.phase {
            CheckPhase::Clean | CheckPhase::Found(_) => 0,
            CheckPhase::Shell => if self.i < self.count {
                ((self.count - 1 - self.i) * (2 * self.count + 1) + 2 * self.i) as nat
            } else { 0 },
            CheckPhase::Near => if self.j < self.i && self.i < self.count {
                ((self.count - 1 - self.i) * (2 * self.count + 1) + 2 * (self.i - self.j) + 1) as nat
            } else { 0 },
            CheckPhase::Apart => if self.j < self.i && self.i < self.count {
                ((self.count - 1 - self.i) * (2 * self.count + 1) + 2 * (self.i - self.j)) as nat
            } else { 0 },
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PolygonCheck {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.valid(),
            out.count() == count,
            forall|h: int| !#[trigger] out.shell_checked(h),
            forall|h: int, g: int| !#[trigger] out.pair_checked(h, g),
    ))]
    pub(crate) fn new(count: usize) -> Self {
        if count <= 1 {
            Self { count, i: 1, j: 1, phase: CheckPhase::Clean }
        } else {
            Self { count, i: 1, j: 1, phase: CheckPhase::Shell }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out == self.ask(),
            out matches RingCheck::InShell(h) ==> 1 <= h < self.count(),
            out matches RingCheck::Near(h, g) ==> 1 <= g < h < self.count(),
            out matches RingCheck::Apart(h, g) ==> 1 <= g < h < self.count(),
            out matches RingCheck::Done(None) ==> (forall|h: int| 1 <= h < self.count() ==> #[trigger] self.shell_checked(h)),
            out matches RingCheck::Done(None) ==> (forall|h: int, g: int| 1 <= g < h < self.count() ==> #[trigger] self.pair_checked(h, g)),
    ))]
    pub(crate) fn next(&self) -> RingCheck {
        match self.phase {
            CheckPhase::Shell => RingCheck::InShell(self.i),
            CheckPhase::Near => RingCheck::Near(self.i, self.j),
            CheckPhase::Apart => RingCheck::Apart(self.i, self.j),
            CheckPhase::Found(defect) => RingCheck::Done(Some(defect)),
            CheckPhase::Clean => RingCheck::Done(None),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).valid(),
        ensures
            final(self).valid(),
            final(self).count() == old(self).count(),
            !(old(self).ask() is Done) ==> final(self).remaining() < old(self).remaining(),
            forall|h: int| #[trigger] old(self).shell_checked(h) ==> final(self).shell_checked(h),
            forall|h: int, g: int| #[trigger] old(self).pair_checked(h, g) ==> final(self).pair_checked(h, g),
            forall|k: int| #[trigger] final(self).shell_checked(k) ==> old(self).shell_checked(k)
                || (answer && (old(self).ask() matches RingCheck::InShell(h) && k == h as int)),
            forall|a: int, b: int| #[trigger] final(self).pair_checked(a, b) ==> old(self).pair_checked(a, b)
                || (!answer && (old(self).ask() matches RingCheck::Near(h, g) && a == h as int && b == g as int))
                || (answer && (old(self).ask() matches RingCheck::Apart(h, g) && a == h as int && b == g as int)),
            old(self).ask() matches RingCheck::InShell(_) && !answer ==> final(self).ask() == RingCheck::Done(Some(Defect::Shell)),
            old(self).ask() matches RingCheck::Apart(_, _) && !answer ==> final(self).ask() == RingCheck::Done(Some(Defect::Holes)),
            match old(self).ask() { RingCheck::Near(h, g) => answer ==> final(self).ask() == RingCheck::Apart(h, g), _ => true },
    ))]
    pub(crate) fn advance(&mut self, answer: bool) {
        #[cfg(verus_keep_ghost)]
        proof! {
            let c = self.count as int;
            let i = self.i as int;
            assert((c - 1 - i) * (2 * c + 1) - (c - 1 - (i + 1)) * (2 * c + 1) == 2 * c + 1) by (nonlinear_arith);
        }
        match self.phase {
            CheckPhase::Shell => {
                if !answer {
                    self.phase = CheckPhase::Found(Defect::Shell);
                } else if self.i > 1 {
                    self.j = 1;
                    self.phase = CheckPhase::Near;
                } else if self.i + 1 < self.count {
                    self.i += 1;
                    self.j = 1;
                    self.phase = CheckPhase::Shell;
                } else {
                    self.i += 1;
                    self.phase = CheckPhase::Clean;
                }
            }
            CheckPhase::Near => {
                if answer {
                    self.phase = CheckPhase::Apart;
                } else if self.j + 1 < self.i {
                    self.j += 1;
                } else if self.i + 1 < self.count {
                    self.i += 1;
                    self.j = 1;
                    self.phase = CheckPhase::Shell;
                } else {
                    self.i += 1;
                    self.phase = CheckPhase::Clean;
                }
            }
            CheckPhase::Apart => {
                if !answer {
                    self.phase = CheckPhase::Found(Defect::Holes);
                } else if self.j + 1 < self.i {
                    self.j += 1;
                    self.phase = CheckPhase::Near;
                } else if self.i + 1 < self.count {
                    self.i += 1;
                    self.j = 1;
                    self.phase = CheckPhase::Shell;
                } else {
                    self.i += 1;
                    self.phase = CheckPhase::Clean;
                }
            }
            CheckPhase::Found(_) | CheckPhase::Clean => {}
        }
    }
}
