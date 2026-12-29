//! The seals of a pack hold each of its positions once.

use crate::{line::Lsn, seal_archive_step as step};
use vstd::prelude::*;

verus! {

/// `seals` are pairs of a seal's previous last position and its last one. They cover `first..=last` without a hole.
#[verifier::opaque]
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
    reveal(tiled);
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
    reveal(tiled);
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
    reveal(tiled);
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

/// A packet accepted for encoding has exactly the start that decoding checks against its index slot.
fn encoded_start(next: Option<u64>, first: u64, same_database: bool) {
    let member = step::pack_member(next, first, same_database);
    let indexed = step::indexed_packet(next, first, first);
    assert(member == (same_database && indexed));
}

/// A named pack whose packets pass the index and final range checks covers every position exactly once.
/// Each pair gives the predecessor of the packet's first record and its inclusive last record.
fn walked(first: u64, last: u64, seals: &Vec<(u64, u64)>, slots: &Vec<u64>) -> (accepted: bool)
    ensures
        accepted ==> tiled(seals@, first as int, last as int),
        accepted ==> first > 0 && first <= last && seals.len() == slots.len(),
        first > 0 && first <= last && seals.len() == 1 && slots.len() == 1
            && seals@[0].0 + 1 == first && seals@[0].1 == last && slots@[0] == first ==> accepted,
{
    if !step::valid_pack_name(true, first, last) || seals.len() != slots.len() { return false; }
    let mut reached = first - 1;
    let mut i: usize = 0;
    assert(tiled(seals@.take(0), first as int, reached as int)) by { reveal(tiled); }
    while i < seals.len()
        invariant
            i <= seals.len(),
            seals.len() > 0 ==> i < seals.len(),
            i == 0 ==> reached + 1 == first,
            seals.len() == slots.len(),
            first > 0,
            first <= last,
            tiled(seals@.take(i as int), first as int, reached as int),
        decreases seals.len() - i,
    {
        let (previous_last, end) = seals[i];
        let Some(start) = Lsn(previous_last).next() else { return false; };
        let Some(next) = Lsn(reached).next() else { return false; };
        if !step::indexed_packet(Some(next.0), slots[i], start.0) || start.0 > end { return false; }
        proof {
            let taken = seals@.take(i + 1);
            assert(taken.drop_last() =~= seals@.take(i as int));
            assert(taken.last() == seals@[i as int]);
            assert(tiled(taken, first as int, end as int)) by { reveal(tiled); }
            if i + 1 == seals.len() {
                assert(taken =~= seals@);
            }
        }
        reached = end;
        i += 1;
        if i == seals.len() { return step::ends_at(Some(reached), last); }
    }
    false
}

}
