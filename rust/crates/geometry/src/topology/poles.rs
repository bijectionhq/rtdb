//! The poles as an area's edges reach them: which pole an edge runs over, on which side of it the area lies, and what several
//! sectors around a pole cover together.
//!
//! `verification/verus/pole_angles` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{Pos, boxes::{HALF_TURN, POLE}, float::{at_most, greatest, lowered, raised}};

#[cfg(verus_keep_ghost)]
use crate::{boxes::south_pole, float::{ieee, in_order, number, one_is_at_most, ordered_are_numbers}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far from half a turn the longitudes of an edge over a pole may lie: far above the rounding of a longitude, far below
/// any edge's width.
const SLACK_DEGREES: f64 = 1e-12;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn at_a_pole(latitude: f64, south: f64) -> bool { POLE.ieee_le(latitude) || latitude.ieee_le(south) }

pub open spec fn in_a_run(runs: Seq<(f64, f64)>, x: f64) -> bool {
    exists|i: int| 0 <= i < runs.len() && (#[trigger] runs[i]).0.ieee_le(x) && x.ieee_le(runs[i].1)
}

/// An edge along a meridian goes north where it reaches the north pole or leaves the south one.
pub open spec fn goes_north(north: bool, reaches: bool) -> bool { if north { reaches } else { !reaches } }

/// Each run begins no further west than the next, and past zero.
pub open spec fn by_their_west(runs: Seq<(f64, f64)>) -> bool {
    &&& forall|i: int| 0 <= i < runs.len() ==> 0.0f64.ieee_le((#[trigger] runs[i]).0) && number(runs[i].1)
    &&& forall|i: int, j: int| 0 <= i <= j < runs.len() ==> (#[trigger] runs[i]).0.ieee_le((#[trigger] runs[j]).0)
}

/// Each piece goes from west to east and ends where the next one begins, or before.
pub open spec fn apart(pieces: Seq<(f64, f64)>) -> bool {
    &&& forall|i: int| 0 <= i < pieces.len() ==> (#[trigger] pieces[i]).0.ieee_le(pieces[i].1)
    &&& forall|i: int, j: int| 0 <= i < j < pieces.len() ==> (#[trigger] pieces[i]).1.ieee_le((#[trigger] pieces[j]).0)
}

/// Past zero, the pieces have the places that the runs have.
pub open spec fn cover_alike(runs: Seq<(f64, f64)>, pieces: Seq<(f64, f64)>) -> bool {
    &&& forall|x: f64| #[trigger] in_a_run(runs, x) && !x.ieee_le(0.0f64) ==> in_a_run(pieces, x)
    &&& forall|x: f64| #[trigger] in_a_run(pieces, x) ==> in_a_run(runs, x)
}

/// As far east as one of the runs goes, or zero.
pub open spec fn reached_by(runs: Seq<(f64, f64)>, reached: f64) -> bool {
    &&& 0.0f64.ieee_le(reached)
    &&& reached == 0.0f64 || exists|r: int| 0 <= r < runs.len() && (#[trigger] runs[r]).1 == reached
}

proof fn in_more(runs: Seq<(f64, f64)>, run: (f64, f64), x: f64)
    ensures in_a_run(runs.push(run), x) == (in_a_run(runs, x) || run.0.ieee_le(x) && x.ieee_le(run.1)),
{
    let all = runs.push(run);
    if in_a_run(all, x) {
        let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0.ieee_le(x) && x.ieee_le(all[i].1);
        if i < runs.len() { assert(runs[i] == all[i]); }
    }
    if in_a_run(runs, x) {
        let i = choose|i: int| 0 <= i < runs.len() && (#[trigger] runs[i]).0.ieee_le(x) && x.ieee_le(runs[i].1);
        assert(all[i] == runs[i]);
    }
    assert(all[runs.len() as int] == run);
}

}

/// The latitude of the pole that an edge runs over or ends at, if any: it runs along meridians there. An edge over a pole has
/// its ends half a turn apart, `turned` being the way east from one to the other, and passes the pole on the ends' side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|south: f64| #[trigger] south_pole(south) && {
        &&& at_a_pole(p@[1], south) ==> out == Some(p@[1])
        &&& !at_a_pole(p@[1], south) && at_a_pole(q@[1], south) ==> out == Some(q@[1])
        &&& out matches Some(pole) ==> pole == POLE || at_a_pole(pole, south)
        &&& out is None ==> !at_a_pole(p@[1], south) && !at_a_pole(q@[1], south)
    },
))]
pub(super) fn pole_of(p: Pos, q: Pos, turned: f64) -> Option<f64> {
    let south = lowered(0.0, POLE);
    #[cfg(verus_keep_ghost)]
    proof! { assert(south_pole(south)); }
    if at_most(POLE, p[1]) || at_most(p[1], south) { return Some(p[1]); }
    if at_most(POLE, q[1]) || at_most(q[1], south) { return Some(q[1]); }
    if !at_most(lowered(HALF_TURN, SLACK_DEGREES), turned) || !at_most(turned, raised(HALF_TURN, SLACK_DEGREES)) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0.0f64.ieee_le(0.0f64) && 0.0f64.ieee_le(90.0f64) && 90.0f64.ieee_le(1e308f64)) by (bit_vector);
        ordered_are_numbers(south, 0.0f64);
    }
    Some(if at_most(raised(p[1], q[1]), 0.0) { south } else { POLE })
}

/// Whether an area lies east of the edge by which its boundary reaches a pole, or leaves it. Left of an edge that goes north to
/// the pole is west, and going the other way, or at the other pole, or with the area on the right, each turns that round.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if goes_north(north, reaches) { !on_the_left } else { on_the_left },
))]
pub(super) fn has_the_area_east(north: bool, reaches: bool, on_the_left: bool) -> bool {
    (north == reaches) != on_the_left
}

/// What the runs cover, in pieces of which no two share more than an end. The runs are given by their western ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), by_their_west(runs@),
    ensures apart(out@), cover_alike(runs@, out@),
))]
pub(super) fn counted_once(runs: &[(f64, f64)]) -> Vec<(f64, f64)> {
    let mut pieces: Vec<(f64, f64)> = Vec::with_capacity(runs.len());
    let mut reached = 0.0;
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(0.0f64.ieee_le(0.0f64)) by (bit_vector); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= runs@.len(), ieee(), by_their_west(runs@), apart(pieces@), cover_alike(runs@.take(at as int), pieces@),
            reached_by(runs@.take(at as int), reached),
            forall|i: int| 0 <= i < pieces@.len() ==> (#[trigger] pieces@[i]).1.ieee_le(reached),
        decreases runs@.len() - at,
    ))]
    while at < runs.len() {
        let (west, east) = runs[at];
        let from = greatest(west, reached);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost seen = runs@.take(at as int); let ghost before = pieces@; let ghost so_far = reached; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(runs@[at as int] == (west, east));
            ordered_are_numbers(0.0f64, west);
            ordered_are_numbers(0.0f64, so_far);
            one_is_at_most(east, so_far);
            assert(runs@.take(at + 1) =~= seen.push((west, east)));
        }
        if !at_most(east, reached) {
            if at_most(from, east) { pieces.push((from, east)); }
            reached = east;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let all = runs@.take(at + 1);
            if !east.ieee_le(so_far) {
                in_order(0.0f64, so_far, east);
                assert(all[at as int].1 == east);
                assert forall|i: int| 0 <= i < pieces@.len() implies (#[trigger] pieces@[i]).1.ieee_le(reached) by {
                    if i < before.len() { assert(pieces@[i] == before[i]); in_order(before[i].1, so_far, east); }
                }
                assert forall|i: int, j: int| 0 <= i < j < pieces@.len() implies (#[trigger] pieces@[i]).1.ieee_le((#[trigger] pieces@[j]).0) by {
                    assert(pieces@[i] == before[i]);
                    if j < before.len() { assert(pieces@[j] == before[j]); } else { in_order(before[i].1, so_far, from); }
                }
            } else if so_far != 0.0f64 {
                let r = choose|r: int| 0 <= r < seen.len() && (#[trigger] seen[r]).1 == so_far;
                assert(all[r] == seen[r]);
            }
            assert forall|x: f64| #[trigger] in_a_run(all, x) && !x.ieee_le(0.0f64) implies in_a_run(pieces@, x) by {
                in_more(seen, (west, east), x);
                in_more(before, (from, east), x);
                if !in_a_run(seen, x) {
                    if east.ieee_le(so_far) { in_order(x, east, so_far); }
                    if x.ieee_le(so_far) {
                        // The run that reaches so far begins no further east, so it has the place already.
                        assert(so_far != 0.0f64);
                        let r = choose|r: int| 0 <= r < seen.len() && (#[trigger] seen[r]).1 == so_far;
                        assert(runs@[r] == seen[r]);
                        in_order(seen[r].0, west, x);
                        assert(in_a_run(seen, x));
                    } else {
                        ordered_are_numbers(west, x);
                        one_is_at_most(x, so_far);
                        in_order(so_far, x, east);
                        in_order(from, x, east);
                    }
                }
            }
            assert forall|x: f64| #[trigger] in_a_run(pieces@, x) implies in_a_run(all, x) by {
                in_more(seen, (west, east), x);
                in_more(before, (from, east), x);
                if !in_a_run(before, x) { in_order(west, from, x); }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(runs@.take(runs@.len() as int) =~= runs@); }
    pieces
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_two_sectors_share_counts_once() {
        let runs = [(0.0, 90.0), (45.0, 60.0), (60.0, 120.0), (200.0, 210.0), (210.0, 220.0)];
        assert_eq!(counted_once(&runs), [(0.0, 90.0), (90.0, 120.0), (200.0, 210.0), (210.0, 220.0)]);
        assert_eq!(counted_once(&[]), []);
    }

    #[test]
    fn an_edge_over_a_pole_is_told_by_its_longitudes() {
        assert_eq!(pole_of([10.0, 80.0], [-170.0, 70.0], 180.0), Some(90.0));
        assert_eq!(pole_of([10.0, -80.0], [-170.0, 70.0], 180.0), Some(-90.0));
        assert_eq!(pole_of([10.0, 80.0], [20.0, 90.0], 10.0), Some(90.0));
        assert_eq!(pole_of([10.0, 80.0], [20.0, 70.0], 10.0), None);
        assert_eq!(pole_of([10.0, 80.0], [-170.0, 70.0], 180.0 + 2e-12), None);
    }
}
