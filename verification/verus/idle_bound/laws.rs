// What a grant, a reader and an owner of time rely on when they take the time of an idle Beacon.

use crate::{Lsn, SegmentId, SignedPosition, lapse::{ClockBounds, SafeLowerBound}, idle::IdleRound, idle_bound::*};
use vstd::prelude::*;

verus! {

/// Two rounds with the same votes, each in an order of its own.
pub open spec fn same_votes(one: IdleRound, other: IdleRound) -> bool {
    &&& one.through == other.through && one.stamps.nonce == other.stamps.nonce && one.stamps.segment == other.stamps.segment
    &&& forall|vote: SignedPosition| #[trigger] one.stamps.stamps@.contains(vote) <==> other.stamps.stamps@.contains(vote)
}

pub open spec fn same_rounds(one: Seq<IdleRound>, other: Seq<IdleRound>) -> bool {
    one.len() == other.len() && forall|i: int| 0 <= i < one.len() ==> same_votes(#[trigger] one[i], other[i])
}

/// A vote of the one round is found in the other.
proof fn found(one: IdleRound, other: IdleRound, i: int) -> (k: int)
    requires same_votes(one, other), 0 <= i < other.stamps.stamps@.len(),
    ensures 0 <= k < one.stamps.stamps@.len(), one.stamps.stamps@[k] == other.stamps.stamps@[i],
{
    let (a, b) = (one.stamps.stamps@, other.stamps.stamps@);
    assert(b.contains(b[i]) && a.contains(b[i]));
    choose|k: int| 0 <= k < a.len() && a[k] == b[i]
}

proof fn joined_carries_over(one: IdleRound, other: IdleRound, same_one: IdleRound, same_other: IdleRound)
    requires same_votes(one, same_one), same_votes(other, same_other), joined(one, other),
    ensures joined(same_one, same_other),
{
    if one.stamps.segment == other.stamps.segment {
        assert forall|i: int, j: int| 0 <= i < same_one.stamps.stamps@.len() && 0 <= j < same_other.stamps.stamps@.len()
            implies agree(#[trigger] same_one.stamps.stamps@[i], #[trigger] same_other.stamps.stamps@[j]) by {
            let k = found(one, same_one, i);
            let m = found(other, same_other, j);
            assert(agree(one.stamps.stamps@[k], other.stamps.stamps@[m]));
        }
    }
}

proof fn carries_over(one: Seq<IdleRound>, other: Seq<IdleRound>, at: Lsn)
    requires same_rounds(one, other), whole(one, at),
    ensures whole(other, at),
{
    let last = one.len() - 1;
    assert(same_votes(one[last], other[last]));
    assert forall|i: int| 0 <= i < other[last].stamps.stamps@.len() implies before(#[trigger] other[last].stamps.stamps@[i], at) by {
        let k = found(one[last], other[last], i);
        assert(before(one[last].stamps.stamps@[k], at));
    }
    assert forall|a: int| 0 <= a < last implies appended(#[trigger] other[a], at) by {
        assert(same_votes(one[a], other[a]) && appended(one[a], at));
        assert forall|i: int| 0 <= i < other[a].stamps.stamps@.len()
            implies holds(#[trigger] other[a].stamps.stamps@[i], other[a].through, at) by {
            let k = found(one[a], other[a], i);
            assert(holds(one[a].stamps.stamps@[k], one[a].through, at));
        }
    }
    assert forall|a: int, b: int| 0 <= a < other.len() && 0 <= b < other.len() implies #[trigger] joined(other[a], other[b]) by {
        assert(same_votes(one[a], other[a]) && same_votes(one[b], other[b]) && joined(one[a], one[b]));
        joined_carries_over(one[a], one[b], other[a], other[b]);
    }
}

// LAW: the verdict on the rounds of a Beacon does not depend on the order in which the votes of a round stand.
proof fn the_order_of_the_votes_decides_nothing(one: Seq<IdleRound>, other: Seq<IdleRound>, at: Lsn)
    requires same_rounds(one, other),
    ensures whole(one, at) == whole(other, at),
{
    assert(same_rounds(other, one)) by {
        assert forall|i: int| 0 <= i < other.len() implies same_votes(#[trigger] other[i], one[i]) by {
            assert(same_votes(one[i], other[i]));
        }
    }
    if whole(one, at) { carries_over(one, other, at); }
    if whole(other, at) { carries_over(other, one, at); }
}

// LAW: two votes for one position of a segment that name two chains are a split history, whichever rounds they come from, the
// fresh one too. Such a Beacon proves no time, and two such votes are named.
fn a_split_history_is_refused_and_named(rounds: &[IdleRound], at: Lsn, a: usize, i: usize, b: usize, j: usize) {
    if a >= rounds.len() || b >= rounds.len() { return; }
    if i >= rounds[a].stamps.stamps.len() || j >= rounds[b].stamps.stamps.len() { return; }
    let accepted = is_whole(rounds, at);
    let named = two_histories(rounds);
    proof {
        let (one, other) = (rounds@[a as int], rounds@[b as int]);
        let (vote, against) = (one.stamps.stamps@[i as int], other.stamps.stamps@[j as int]);
        if one.stamps.segment == other.stamps.segment && vote.accepted.0 == against.accepted.0 && vote.chain@ != against.chain@ {
            assert(!agree(vote, against));
            assert(!joined(one, other));
            assert(!accepted && named is Some);
        }
    }
    if let Some((one, other)) = named {
        assert(standing(one, rounds@).accepted.0 == standing(other, rounds@).accepted.0);
        assert(standing(one, rounds@).chain@ != standing(other, rounds@).chain@);
        assert(rounds@[one.round as int].stamps.segment == rounds@[other.round as int].stamps.segment);
    }
}

/// Where two votes for one segment differ in their chain, they stand at two positions.
pub open spec fn only_longer(rounds: Seq<IdleRound>) -> bool {
    forall|a: int, b: int, i: int, j: int| 0 <= a < rounds.len() && 0 <= b < rounds.len()
        && 0 <= i < rounds[a].stamps.stamps@.len() && 0 <= j < rounds[b].stamps.stamps@.len()
        && rounds[a].stamps.segment == rounds[b].stamps.segment
        && (#[trigger] rounds[a].stamps.stamps@[i]).chain@ != (#[trigger] rounds[b].stamps.stamps@[j]).chain@
        ==> rounds[a].stamps.stamps@[i].accepted.0 != rounds[b].stamps.stamps@[j].accepted.0
}

// LAW: a later round that carries a longer history is no split. Neither are two segments, each with a history of its own.
fn a_longer_history_is_no_split(rounds: &[IdleRound]) {
    let named = two_histories(rounds);
    proof {
        if only_longer(rounds@) {
            assert forall|a: int, b: int| 0 <= a < rounds@.len() && 0 <= b < rounds@.len()
                implies #[trigger] joined(rounds@[a], rounds@[b]) by {
                if rounds@[a].stamps.segment == rounds@[b].stamps.segment {
                    assert forall|i: int, j: int|
                        0 <= i < rounds@[a].stamps.stamps@.len() && 0 <= j < rounds@[b].stamps.stamps@.len()
                        implies agree(#[trigger] rounds@[a].stamps.stamps@[i], #[trigger] rounds@[b].stamps.stamps@[j]) by {}
                }
            }
            assert(named is None);
        }
    }
}

// LAW: no round is both the fresh one of a Beacon and an append before it. So a replayed acknowledgement never says that the
// log was idle.
proof fn a_replay_is_never_fresh(round: IdleRound, at: Lsn, other: Lsn)
    requires fresh(round, at),
    ensures !appended(round, other),
{}

pub open spec fn covers(wide: ClockBounds, bounds: ClockBounds) -> bool {
    &&& bounds.max_behind_us <= wide.max_behind_us && bounds.max_ahead_us <= wide.max_ahead_us
    &&& bounds.max_rate_ppm <= wide.max_rate_ppm
}

proof fn none_is_later(asked: SafeLowerBound, rounds: Seq<Folded>, n: nat, i: int)
    requires n <= rounds.len(), 0 <= i < n,
    ensures
        latest(asked, rounds, n) >= asked.floor(), latest(asked, rounds, n) >= rounds[i].bound.floor(),
        covers(widest(asked, rounds, n), asked.policy()), covers(widest(asked, rounds, n), rounds[i].bound.policy()),
    decreases n,
{
    reveal(latest);
    reveal(widest);
    if n > 1 {
        none_is_later(asked, rounds, (n - 1) as nat, if i == n - 1 { 0 } else { i });
    } else {
        assert(latest(asked, rounds, 0) == asked.floor() && widest(asked, rounds, 0) == asked.policy());
    }
}

proof fn one_of_them_proves_it(asked: SafeLowerBound, rounds: Seq<Folded>, n: nat)
    requires n <= rounds.len(),
    ensures
        latest(asked, rounds, n) == asked.floor()
            || exists|i: int| 0 <= i < n && latest(asked, rounds, n) == (#[trigger] rounds[i]).bound.floor(),
    decreases n,
{
    reveal(latest);
    if n > 0 {
        one_of_them_proves_it(asked, rounds, (n - 1) as nat);
        assert(rounds[n - 1].bound.floor() == rounds[n - 1].bound.floor());
    }
}

// LAW: the time of a Beacon is never before a time that one of its rounds proves, one of them does prove it, and a commit
// still fits above it. Its bounds cover the bounds of every round.
fn a_beacon_takes_the_latest_time(
    own: SegmentId, at: Lsn, older: &[SegmentId], asked: SafeLowerBound, rounds: &[Folded], i: usize,
) {
    let Some(proven) = lower_bound(own, at, older, asked, rounds) else { return; };
    if i >= rounds.len() { return; }
    proof {
        none_is_later(asked, rounds@, rounds@.len(), i as int);
        one_of_them_proves_it(asked, rounds@, rounds@.len());
    }
    assert(proven.floor() >= asked.floor() && proven.floor() >= rounds@[i as int].bound.floor());
    assert(proven.floor() == asked.floor() || exists|k: int| 0 <= k < rounds@.len() && proven.floor() == (#[trigger] rounds@[k]).bound.floor());
    assert(covers(proven.policy(), asked.policy()) && covers(proven.policy(), rounds@[i as int].bound.policy()));
    assert(proven.floor() < i64::MAX - 1);
}

proof fn rounds_ascend(own: SegmentId, at: Lsn, older: Seq<SegmentId>, rounds: Seq<Folded>, i: int, j: int)
    requires in_order(own, at, older, rounds), 0 <= i < j < rounds.len(),
    ensures rounds[i].through.0 < rounds[j].through.0,
    decreases j - i,
{
    assert(stands(rounds, j, own, at, older));
    if i < j - 1 { rounds_ascend(own, at, older, rounds, i, j - 1); }
}

// LAW: a Beacon folds an append once, so nobody counts one acknowledgement twice.
fn no_append_is_folded_twice(
    own: SegmentId, at: Lsn, older: &[SegmentId], asked: SafeLowerBound, rounds: &[Folded], i: usize, j: usize,
) {
    let proven = lower_bound(own, at, older, asked, rounds);
    if i >= j || j >= rounds.len() || proven.is_none() { return; }
    proof { rounds_ascend(own, at, older@, rounds@, i as int, j as int); }
    assert(rounds@[i as int].through.0 != rounds@[j as int].through.0);
}

proof fn votes_are_covered(floor: ClockBounds, votes: Seq<SignedPosition>, n: nat)
    requires n <= votes.len(),
    ensures
        covers(votes_widen(floor, votes, n), floor),
        forall|k: int| 0 <= k < n ==> covers(votes_widen(floor, votes, n), of_keeper((#[trigger] votes[k]).clock_bounds)),
    decreases n,
{
    reveal(votes_widen);
    if n > 0 { votes_are_covered(floor, votes, (n - 1) as nat); }
}

proof fn rounds_are_covered(floor: ClockBounds, rounds: Seq<IdleRound>, n: nat, i: int, k: int)
    requires n <= rounds.len(), 0 <= i < n, 0 <= k < rounds[i].stamps.stamps@.len(),
    ensures covers(rounds_widen(floor, rounds, n), of_keeper(rounds[i].stamps.stamps@[k].clock_bounds)),
    decreases n,
{
    reveal(rounds_widen);
    let votes = rounds[n - 1].stamps.stamps@;
    votes_are_covered(rounds_widen(floor, rounds, (n - 1) as nat), votes, votes.len());
    if i < n - 1 { rounds_are_covered(floor, rounds, (n - 1) as nat, i, k); }
}

// LAW: the bounds that an opened Beacon is replayed under are never narrower than what a keeper signed.
fn no_signed_bound_shrinks(floor: ClockBounds, rounds: &[IdleRound], i: usize, k: usize) {
    let Some(bounds) = signed_bounds(floor, rounds) else { return; };
    if i >= rounds.len() || k >= rounds[i].stamps.stamps.len() { return; }
    proof { rounds_are_covered(floor, rounds@, rounds@.len(), i as int, k as int); }
    assert(covers(bounds, of_keeper(rounds@[i as int].stamps.stamps@[k as int].clock_bounds)));
}

}
