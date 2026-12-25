//! The seals of a pack hold each of its positions once.

use crate::pack_walk::*;
use vstd::prelude::*;

verus! {

/// `seals` are pairs of a seal's previous last position and its last one. They cover `first..=last` without a hole.
spec fn tiled(seals: Seq<(u64, u64)>, first: int, last: int) -> bool
    decreases seals.len(),
{
    if seals.len() == 0 {
        last == first - 1
    } else {
        let end = seals.last();
        tiled(seals.drop_last(), first, end.0 as int) && end.0 < end.1 && last == end.1
    }
}

spec fn holds(seals: Seq<(u64, u64)>, i: int, at: int) -> bool { 0 <= i < seals.len() && seals[i].0 < at <= seals[i].1 }

proof fn seals_lie_inside(seals: Seq<(u64, u64)>, first: int, last: int, i: int)
    requires tiled(seals, first, last), 0 <= i < seals.len(),
    ensures first - 1 <= seals[i].0 < seals[i].1 <= last,
    decreases seals.len(),
{
    let end = seals.last();
    let front = seals.drop_last();
    assert(tiled(front, first, end.0 as int));
    if front.len() > 0 {
        seals_lie_inside(front, first, end.0 as int, front.len() - 1);
    }
    if i < front.len() {
        seals_lie_inside(front, first, end.0 as int, i);
        assert(front[i] == seals[i]);
    } else {
        assert(seals[i] == end);
    }
}

/// No position is left out.
proof fn every_position_has_a_seal(seals: Seq<(u64, u64)>, first: int, last: int, at: int) -> (i: int)
    requires tiled(seals, first, last), first <= at <= last,
    ensures holds(seals, i, at),
    decreases seals.len(),
{
    let end = seals.last();
    if at > end.0 {
        seals.len() - 1
    } else {
        let i = every_position_has_a_seal(seals.drop_last(), first, end.0 as int, at);
        assert(seals.drop_last()[i] == seals[i]);
        i
    }
}

/// No position is in two seals.
proof fn no_position_has_two_seals(seals: Seq<(u64, u64)>, first: int, last: int, i: int, j: int, at: int)
    requires tiled(seals, first, last), holds(seals, i, at), holds(seals, j, at),
    ensures i == j,
    decreases seals.len(),
{
    let end = seals.last();
    let front = seals.drop_last();
    if i < front.len() {
        seals_lie_inside(front, first, end.0 as int, i);
        assert(front[i] == seals[i]);
    }
    if j < front.len() {
        seals_lie_inside(front, first, end.0 as int, j);
        assert(front[j] == seals[j]);
    }
    if i < front.len() && j < front.len() {
        no_position_has_two_seals(front, first, end.0 as int, i, j, at);
    }
}

/// The walk of a pack over the seals that a keeper names. What it takes covers the pack from its first position to its last.
fn walked(first: First, target: Through, through: Through, seals: &Vec<(u64, u64)>) -> (out: Option<(usize, u64)>)
    ensures
        out matches Some((taken, last)) ==> {
            &&& taken <= seals.len()
            &&& tiled(seals@.take(taken as int), first.0 as int, last as int)
            &&& target.0 <= last <= through.0
        },
{
    let Some(mut walk) = SealWalk::begin(first, target, through) else { return None; };
    let mut i: usize = 0;
    while i < seals.len()
        invariant
            i <= seals.len(),
            walk.begun(),
            walk.target() == target.0,
            walk.through() == through.0,
            tiled(seals@.take(i as int), first.0 as int, walk.reached()),
        decreases seals.len() - i,
    {
        let (previous_last, last) = seals[i];
        let Ok(done) = walk.take(Through(previous_last), Through(last)) else { return None; };
        proof {
            let taken = seals@.take(i + 1);
            assert(taken.drop_last() =~= seals@.take(i as int));
            assert(taken.last() == seals@[i as int]);
        }
        i += 1;
        if done { return Some((i, last)); }
    }
    None
}

}
