//! Rings that are cut along the antimeridian.
//!
//! A ring that winds around a pole, or lies on both sides of 180, may be written as one ring with a cut (RFC 7946): out along
//! one side of the meridian, through a pole or a turn, and back along the other side. The cut is interior to the region, so
//! the ring is read without it. No position off the antimeridian is lost by that. `verification/verus/seam_cuts` mounts this
//! file.

#![allow(unexpected_cfgs)]

use crate::{Pos, boxes::{HALF_TURN, POLE}, float::{at_most, lowered}};

#[cfg(verus_keep_ghost)]
use crate::{boxes::{south_pole, western_end}, float::{ieee, in_order}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The numbers below zero that name the antimeridian and the south pole.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Ends {
    pub west: f64,
    pub south: f64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn true_ends(e: Ends) -> bool { western_end(e.west) && south_pole(e.south) && e.west.ieee_le(0.0f64) }

pub(crate) open spec fn at_pole(e: Ends, p: Pos) -> bool { POLE.ieee_le(p@[1]) || p@[1].ieee_le(e.south) }

/// The position is written with the antimeridian's longitude, 180 for the eastern side and -180 for the western one.
pub(crate) open spec fn on_side(e: Ends, p: Pos, eastern: bool) -> bool {
    if eastern { HALF_TURN.ieee_le(p@[0]) } else { p@[0].ieee_le(e.west) }
}

/// The edge is written with one longitude of the antimeridian at both ends.
pub(crate) open spec fn along(e: Ends, edge: (Pos, Pos), eastern: bool) -> bool { on_side(e, edge.0, eastern) && on_side(e, edge.1, eastern) }

pub(crate) open spec fn on_seam_of(e: Ends, p: Pos) -> bool { at_pole(e, p) || on_side(e, p, true) || on_side(e, p, false) }

pub(crate) open spec fn level(p: Pos, q: Pos) -> bool { p@[1].ieee_le(q@[1]) && q@[1].ieee_le(p@[1]) }

pub(crate) open spec fn north_step(run: Seq<Pos>, i: int) -> bool { run[i]@[1].ieee_le(run[i + 1]@[1]) }

pub(crate) open spec fn south_step(run: Seq<Pos>, i: int) -> bool { run[i + 1]@[1].ieee_le(run[i]@[1]) }

/// The run goes out along one side to the position before `turn`, and from there back along the other side to the latitude
/// where it began.
pub(crate) open spec fn cut_at(e: Ends, run: Seq<Pos>, turn: int) -> bool {
    let eastern = on_side(e, run[0], true);
    let up = run[0]@[1].ieee_le(run[turn - 1]@[1]);
    &&& 2 <= turn < run.len()
    &&& !at_pole(e, run[0]) && !at_pole(e, run.last()) && level(run[0], run.last())
    &&& on_side(e, run[0], eastern) && on_side(e, run.last(), !eastern)
    &&& !at_pole(e, run[turn]) && on_side(e, run[turn], !eastern)
    &&& forall|i: int| 0 <= i < run.len() ==> at_pole(e, #[trigger] run[i]) || on_side(e, run[i], eastern == (i < turn))
    &&& !level(run[0], run[turn - 1])
    &&& at_pole(e, run[turn - 1]) || level(run[turn - 1], run[turn])
    &&& forall|i: int| #![trigger north_step(run, i)] #![trigger south_step(run, i)]
        0 <= i < run.len() - 1 ==> if up == (i < turn - 1) { north_step(run, i) } else { south_step(run, i) }
}

pub(crate) open spec fn cut(e: Ends, run: Seq<Pos>) -> bool { exists|turn: int| #[trigger] cut_at(e, run, turn) }

/// The ring's positions from `start` round to the one before it. A ring's last position is its first one.
pub(crate) open spec fn from_start(ring: Seq<Pos>, start: int) -> Seq<Pos> {
    Seq::new((ring.len() - 1) as nat, |i: int| if i < ring.len() - 1 - start { ring[start + i] } else { ring[i - (ring.len() - 1 - start)] })
}

/// The positions off the antimeridian and the poles, in their order.
#[verifier::opaque]
pub(crate) open spec fn off_seam(e: Ends, positions: Seq<Pos>) -> Seq<Pos>
    decreases positions.len(),
{
    if positions.len() == 0 {
        Seq::empty()
    } else {
        let before = off_seam(e, positions.drop_last());
        if on_seam_of(e, positions.last()) { before } else { before.push(positions.last()) }
    }
}

/// These positions are on the seam, and neither the one before them nor the one after them is.
pub(crate) open spec fn whole_run(e: Ends, positions: Seq<Pos>, from: int, to: int) -> bool {
    &&& 0 <= from < to <= positions.len()
    &&& forall|i: int| from <= i < to ==> on_seam_of(e, #[trigger] positions[i])
    &&& from > 0 ==> !on_seam_of(e, positions[from - 1])
    &&& to < positions.len() ==> !on_seam_of(e, positions[to])
}

pub(crate) open spec fn no_cut(e: Ends, positions: Seq<Pos>, up_to: int) -> bool {
    forall|from: int, to: int| #[trigger] whole_run(e, positions, from, to) && to <= up_to ==> !cut(e, positions.subrange(from, to))
}

/// `kept` is a closed ring with every position of the other one that is off the seam, in the same order.
pub(crate) open spec fn joined_on(e: Ends, ring: Seq<Pos>, start: int, kept: Seq<Pos>) -> bool {
    &&& 0 <= start < ring.len() - 1
    &&& kept.len() >= 2 && kept[0] == kept.last() && kept[0] == ring[start] && !on_seam_of(e, kept[0])
    &&& off_seam(e, kept.drop_last()) == off_seam(e, from_start(ring, start))
}

proof fn one_more(e: Ends, positions: Seq<Pos>, p: Pos)
    ensures
        off_seam(e, positions.push(p)) == if on_seam_of(e, p) { off_seam(e, positions) } else { off_seam(e, positions).push(p) },
{
    reveal(off_seam);
    assert(positions.push(p).drop_last() =~= positions);
    assert(positions.push(p).last() == p);
}

/// No position is written with both longitudes of the antimeridian.
proof fn sides_are_apart(e: Ends, p: Pos)
    requires true_ends(e),
    ensures !(on_side(e, p, true) && on_side(e, p, false)),
{
    if on_side(e, p, true) && on_side(e, p, false) {
        in_order(HALF_TURN, p@[0], e.west);
        in_order(HALF_TURN, e.west, 0.0f64);
        assert(!180.0f64.ieee_le(0.0f64)) by (bit_vector);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Ends {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures true_ends(out)))]
    pub(crate) fn new() -> Self {
        let west = lowered(0.0, HALF_TURN);
        let south = lowered(0.0, POLE);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(0.0f64.ieee_le(0.0f64) && 0.0f64.ieee_le(180.0f64) && 180.0f64.ieee_le(1e308f64)) by (bit_vector);
        }
        Self { west, south }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == at_pole(*self, p)))]
    fn pole(&self, p: Pos) -> bool { at_most(POLE, p[1]) || at_most(p[1], self.south) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == on_side(*self, p, eastern)))]
    fn side(&self, p: Pos, eastern: bool) -> bool {
        if eastern { at_most(HALF_TURN, p[0]) } else { at_most(p[0], self.west) }
    }

    /// Whether a position lies on the antimeridian or at a pole.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == on_seam_of(*self, p)))]
    pub(crate) fn seam(&self, p: Pos) -> bool { self.pole(p) || self.side(p, true) || self.side(p, false) }

    /// Whether one of two edges runs along the antimeridian's eastern side and the other along its western one: the two sides of
    /// a cut, as RFC 7946 splits a shape that goes on past 180.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(),
        ensures out == (exists|eastern: bool| #[trigger] along(*self, a, eastern) && along(*self, b, !eastern)),
    ))]
    pub(crate) fn two_sides(&self, a: (Pos, Pos), b: (Pos, Pos)) -> bool {
        let eastern = self.side(a.0, true) && self.side(a.1, true) && self.side(b.0, false) && self.side(b.1, false);
        let western = self.side(a.0, false) && self.side(a.1, false) && self.side(b.0, true) && self.side(b.1, true);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(eastern == (along(*self, a, true) && along(*self, b, false)));
            assert(western == (along(*self, a, false) && along(*self, b, true)));
        }
        eastern || western
    }

    /// Whether a run of positions on the seam is a cut. Its two legs cover the same arc once each, in opposite directions.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), true_ends(*self), ensures out == cut(*self, run@)))]
    fn is_cut(&self, run: &[Pos]) -> bool {
        let n = run.len();
        if n < 3 {
            return false;
        }
        let (first, last) = (run[0], run[n - 1]);
        if self.pole(first) || self.pole(last) || !same_latitude(first, last) {
            return false;
        }
        let eastern = self.side(first, true);
        if !self.side(first, eastern) || !self.side(last, !eastern) {
            return false;
        }
        let mut turn: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                n == run@.len(), turn < n,
                !at_pole(*self, run@[n - 1]) && on_side(*self, run@[n - 1], !eastern),
                forall|i: int| 0 <= i < turn ==> at_pole(*self, #[trigger] run@[i]) || !on_side(*self, run@[i], !eastern),
            decreases n - turn,
        ))]
        while self.pole(run[turn]) || !self.side(run[turn], !eastern) {
            turn += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|t: int| #[trigger] cut_at(*self, run@, t) implies t == turn by {
                assert(at_pole(*self, run@[turn as int]) || on_side(*self, run@[turn as int], eastern == (turn < t)));
                sides_are_apart(*self, run@[turn as int]);
                if t < turn {
                    assert(at_pole(*self, run@[t]) || !on_side(*self, run@[t], !eastern));
                }
            }
        }
        if turn < 2 {
            return false;
        }
        let mut i: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                n == run@.len(), i <= n, eastern == on_side(*self, run@[0], true),
                forall|t: int| #[trigger] cut_at(*self, run@, t) ==> t == turn,
                forall|k: int| 0 <= k < i ==> at_pole(*self, #[trigger] run@[k]) || on_side(*self, run@[k], eastern == (k < turn)),
            decreases n - i,
        ))]
        while i < n {
            if !self.pole(run[i]) && !self.side(run[i], eastern == (i < turn)) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    if cut_at(*self, run@, turn as int) {
                        assert(at_pole(*self, run@[i as int]) || on_side(*self, run@[i as int], eastern == (i < turn)));
                    }
                }
                return false;
            }
            i += 1;
        }
        let end = run[turn - 1];
        if same_latitude(first, end) || !(self.pole(end) || same_latitude(end, run[turn])) {
            return false;
        }
        let up = at_most(first[1], end[1]);
        let mut k: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                n == run@.len(), 2 <= turn < n, k <= n - 1, up == run@[0]@[1].ieee_le(run@[turn - 1]@[1]),
                forall|t: int| #[trigger] cut_at(*self, run@, t) ==> t == turn,
                forall|j: int| #![trigger north_step(run@, j)] #![trigger south_step(run@, j)]
                    0 <= j < k ==> if up == (j < turn - 1) { north_step(run@, j) } else { south_step(run@, j) },
            decreases n - k,
        ))]
        while k < n - 1 {
            let (here, next) = (run[k][1], run[k + 1][1]);
            let right = if up == (k < turn - 1) { at_most(here, next) } else { at_most(next, here) };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(north_step(run@, k as int) == here.ieee_le(next));
                assert(south_step(run@, k as int) == next.ieee_le(here));
            }
            if !right {
                return false;
            }
            k += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(cut_at(*self, run@, turn as int)); }
        true
    }

    /// The ring without its cuts, or `None` where it has none. It starts at its first position off the seam.
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(), true_ends(*self),
        ensures
            out matches Some(kept) ==> exists|start: int| #[trigger] joined_on(*self, ring@, start, kept@),
            out is None && ring@.len() > 3 ==> {
                ||| forall|i: int| 0 <= i < ring@.len() - 1 ==> on_seam_of(*self, #[trigger] ring@[i])
                ||| exists|start: int| 0 <= start < ring@.len() - 1 && !on_seam_of(*self, ring@[start])
                    && no_cut(*self, #[trigger] from_start(ring@, start), ring@.len() - 1)
            },
    ))]
    pub(crate) fn uncut(&self, ring: &[Pos]) -> Option<Vec<Pos>> {
        if ring.len() < 4 {
            return None;
        }
        let n = ring.len() - 1;
        let mut start: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant ieee(), n == ring@.len() - 1, start <= n, forall|i: int| 0 <= i < start ==> on_seam_of(*self, #[trigger] ring@[i]),
            decreases n - start,
        ))]
        while start < n && self.seam(ring[start]) {
            start += 1;
        }
        if start == n {
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost open = from_start(ring@, start as int); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(open.take(0) =~= Seq::<Pos>::empty()); }
        let mut kept: Vec<Pos> = Vec::new();
        let mut changed = false;
        let mut i: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                true_ends(*self), n == ring@.len() - 1, start < n, open == from_start(ring@, start as int), open.len() == n,
                i <= n, !on_seam_of(*self, open[0]),
                off_seam(*self, kept@) == off_seam(*self, open.take(i as int)),
                0 < i < n ==> !on_seam_of(*self, open[i - 1]) || !on_seam_of(*self, open[i as int]),
                i == 0 ==> kept@.len() == 0,
                i > 0 ==> kept@.len() > 0 && kept@[0] == open[0],
                !changed ==> no_cut(*self, open, i as int),
            decreases n - i,
        ))]
        while i < n {
            let p = at(ring, start, i);
            if !self.seam(p) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    one_more(*self, kept@, p);
                    one_more(*self, open.take(i as int), p);
                    assert(open.take(i + 1) =~= open.take(i as int).push(p));
                    assert forall|from: int, to: int| #[trigger] whole_run(*self, open, from, to) && to <= i + 1 && !changed
                        implies !cut(*self, open.subrange(from, to)) by {
                        if to == i + 1 { assert(on_seam_of(*self, open[i as int])); }
                    }
                }
                kept.push(p);
                i += 1;
            } else {
                let mut run: Vec<Pos> = Vec::new();
                let mut j = i;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        ieee(),
                        n == ring@.len() - 1, start < n, open == from_start(ring@, start as int), open.len() == n, i <= j <= n,
                        run@ =~= open.subrange(i as int, j as int),
                        forall|k: int| i <= k < j ==> on_seam_of(*self, #[trigger] open[k]),
                        off_seam(*self, open.take(j as int)) == off_seam(*self, open.take(i as int)),
                    decreases n - j,
                ))]
                while j < n && self.seam(at(ring, start, j)) {
                    let q = at(ring, start, j);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        one_more(*self, open.take(j as int), q);
                        assert(open.take(j + 1) =~= open.take(j as int).push(q));
                    }
                    run.push(q);
                    j += 1;
                }
                let is_cut = self.is_cut(run.as_slice());
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(i < j);
                    assert forall|from: int, to: int| #[trigger] whole_run(*self, open, from, to) && to <= j && !changed && !is_cut
                        implies !cut(*self, open.subrange(from, to)) by {
                        if to > i {
                            assert(to == j);
                            if from > i { assert(on_seam_of(*self, open[from - 1])); }
                            if from < i { assert(on_seam_of(*self, open[i - 1])); }
                            assert(from == i);
                        }
                    }
                }
                let last = if is_cut { 1 } else { run.len() };
                changed = changed || is_cut;
                let mut k: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        ieee(),
                        k <= last <= run@.len(), i > 0, kept@.len() > 0, kept@[0] == open[0],
                        forall|m: int| 0 <= m < run@.len() ==> on_seam_of(*self, #[trigger] run@[m]),
                        off_seam(*self, kept@) == off_seam(*self, open.take(i as int)),
                    decreases last - k,
                ))]
                while k < last {
                    #[cfg(verus_keep_ghost)]
                    proof! { one_more(*self, kept@, run@[k as int]); }
                    kept.push(run[k]);
                    k += 1;
                }
                i = j;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(open.take(n as int) =~= open); }
        if !changed {
            return None;
        }
        let first = kept[0];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(open[0] == ring@[start as int]);
            assert(kept@.push(first).drop_last() =~= kept@);
        }
        kept.push(first);
        let out = Some(kept);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(out matches Some(k) && joined_on(*self, ring@, start as int, k@));
        }
        out
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == level(p, q)))]
fn same_latitude(p: Pos, q: Pos) -> bool { at_most(p[1], q[1]) && at_most(q[1], p[1]) }

/// Position `i` of a closed ring when it is read from `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < ring@.len() - 1, i < ring@.len() - 1,
    ensures out == from_start(ring@, start as int)[i as int],
))]
fn at(ring: &[Pos], start: usize, i: usize) -> Pos {
    let to_the_end = ring.len() - 1 - start;
    if i < to_the_end { ring[start + i] } else { ring[i - to_the_end] }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leg_out_and_back_is_a_cut() {
        let ends = Ends::new();
        assert!(ends.is_cut(&[[180.0, 60.0], [180.0, 90.0], [-180.0, 90.0], [-180.0, 60.0]]));
        assert!(ends.is_cut(&[[-180.0, -10.0], [-180.0, -20.0], [180.0, -20.0], [180.0, -10.0]]));
        // Back to another latitude, one side alone, no way out, a leg that turns twice.
        assert!(!ends.is_cut(&[[180.0, 60.0], [180.0, 90.0], [-180.0, 90.0], [-180.0, 50.0]]));
        assert!(!ends.is_cut(&[[180.0, 60.0], [180.0, 70.0], [180.0, 60.0]]));
        assert!(!ends.is_cut(&[[180.0, 60.0], [-180.0, 60.0]]));
        assert!(!ends.is_cut(&[[180.0, 60.0], [180.0, 80.0], [180.0, 70.0], [-180.0, 70.0], [-180.0, 60.0]]));
    }

    #[test]
    fn a_ring_round_the_pole_loses_its_cut_alone() {
        let ends = Ends::new();
        let ring = [[180.0, 60.0], [180.0, 90.0], [-180.0, 90.0], [-180.0, 60.0], [-90.0, 60.0], [0.0, 60.0], [90.0, 60.0], [180.0, 60.0]];
        // Its last position is its first, so the run at the cut goes on from the end to the start.
        let kept = ends.uncut(&ring);
        assert_eq!(kept, Some(vec![[-90.0, 60.0], [0.0, 60.0], [90.0, 60.0], [180.0, 60.0], [-90.0, 60.0]]));
        assert_eq!(ends.uncut(&[[180.0, 0.0], [180.0, 10.0], [170.0, 10.0], [170.0, 0.0], [180.0, 0.0]]), None);
        assert_eq!(ends.uncut(&[[0.0, 0.0], [1.0, 0.0], [0.0, 0.0]]), None);
    }
}
