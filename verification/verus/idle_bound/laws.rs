// What a grant, a reader and an owner of time rely on when they take the time of an idle Beacon.

use crate::{ClockBounds, Lsn, SafeLowerBound, SegmentId, SignedPosition, idle::IdleRound, idle_bound::*};
use vstd::prelude::*;

verus! {

/// Two rounds with the same votes, each in an order of its own.
pub open spec fn same_votes(one: IdleRound, other: IdleRound) -> bool {
    &&& one.through == other.through && one.stamps.nonce == other.stamps.nonce
    &&& forall|vote: SignedPosition| #[trigger] one.stamps.stamps@.contains(vote) <==> other.stamps.stamps@.contains(vote)
}

proof fn carries_over(one: IdleRound, other: IdleRound, at: Lsn)
    requires same_votes(one, other), appended(one, at),
    ensures appended(other, at),
{
    let (a, b) = (one.stamps.stamps@, other.stamps.stamps@);
    assert forall|i: int| 0 <= i < b.len() implies holds(#[trigger] b[i], other.through, at) by {
        assert(b.contains(b[i]) && a.contains(b[i]));
        let k = choose|k: int| 0 <= k < a.len() && a[k] == b[i];
        assert(holds(a[k], one.through, at));
    }
    assert forall|i: int, j: int| 0 <= i < b.len() && 0 <= j < b.len() implies agree(#[trigger] b[i], #[trigger] b[j]) by {
        assert(b.contains(b[i]) && b.contains(b[j]));
        assert(a.contains(b[i]) && a.contains(b[j]));
        let k = choose|k: int| 0 <= k < a.len() && a[k] == b[i];
        let m = choose|m: int| 0 <= m < a.len() && a[m] == b[j];
        assert(agree(a[k], a[m]));
    }
}

// LAW: the verdict on an append round does not depend on the order in which its votes stand.
proof fn the_order_of_the_votes_decides_nothing(one: IdleRound, other: IdleRound, at: Lsn)
    requires same_votes(one, other),
    ensures appended(one, at) == appended(other, at),
{
    if appended(one, at) { carries_over(one, other, at); }
    if appended(other, at) { carries_over(other, one, at); }
}

// LAW: an append round that names two chains at one position is no evidence, wherever the two votes stand.
fn two_histories_are_refused(round: &IdleRound, at: Lsn, i: usize, j: usize) {
    let votes = &round.stamps.stamps;
    if i >= votes.len() || j >= votes.len() || votes[i].accepted.0 != votes[j].accepted.0 { return; }
    let accepted = is_append(round, at);
    proof {
        if votes@[i as int].chain@ != votes@[j as int].chain@ {
            assert(!agree(round.stamps.stamps@[i as int], round.stamps.stamps@[j as int]));
        }
    }
    assert(accepted ==> votes@[i as int].chain@ == votes@[j as int].chain@);
}

// LAW: where two votes of a round differ, two such votes are named. So a refusal can always carry its evidence.
fn a_split_history_is_named(votes: &[SignedPosition], i: usize, j: usize) {
    if i >= votes.len() || j >= votes.len() { return; }
    let found = two_histories(votes);
    assert(!agree(votes@[i as int], votes@[j as int]) ==> found is Some);
    if let Some((one, other)) = found {
        assert(votes@[one as int].accepted.0 == votes@[other as int].accepted.0);
        assert(votes@[one as int].chain@ != votes@[other as int].chain@);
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
        latest(asked, rounds, n) >= asked.at(), latest(asked, rounds, n) >= rounds[i].bound.at(),
        covers(widest(asked, rounds, n), asked.under()), covers(widest(asked, rounds, n), rounds[i].bound.under()),
    decreases n,
{
    if n > 1 {
        none_is_later(asked, rounds, (n - 1) as nat, if i == n - 1 { 0 } else { i });
    } else {
        assert(latest(asked, rounds, 0) == asked.at() && widest(asked, rounds, 0) == asked.under());
    }
}

proof fn one_of_them_proves_it(asked: SafeLowerBound, rounds: Seq<Folded>, n: nat)
    requires n <= rounds.len(),
    ensures
        latest(asked, rounds, n) == asked.at()
            || exists|i: int| 0 <= i < n && latest(asked, rounds, n) == (#[trigger] rounds[i]).bound.at(),
    decreases n,
{
    if n > 0 {
        one_of_them_proves_it(asked, rounds, (n - 1) as nat);
        assert(rounds[n - 1].bound.at() == rounds[n - 1].bound.at());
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
    assert(proven.at() >= asked.at() && proven.at() >= rounds@[i as int].bound.at());
    assert(proven.at() == asked.at() || exists|k: int| 0 <= k < rounds@.len() && proven.at() == (#[trigger] rounds@[k]).bound.at());
    assert(covers(proven.under(), asked.under()) && covers(proven.under(), rounds@[i as int].bound.under()));
    assert(proven.at() < i64::MAX - 1);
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
        forall|k: int| 0 <= k < n ==> covers(votes_widen(floor, votes, n), (#[trigger] votes[k]).clock_bounds),
    decreases n,
{
    if n > 0 { votes_are_covered(floor, votes, (n - 1) as nat); }
}

proof fn rounds_are_covered(floor: ClockBounds, rounds: Seq<IdleRound>, n: nat, i: int, k: int)
    requires n <= rounds.len(), 0 <= i < n, 0 <= k < rounds[i].stamps.stamps@.len(),
    ensures covers(rounds_widen(floor, rounds, n), rounds[i].stamps.stamps@[k].clock_bounds),
    decreases n,
{
    let votes = rounds[n - 1].stamps.stamps@;
    votes_are_covered(rounds_widen(floor, rounds, (n - 1) as nat), votes, votes.len());
    if i < n - 1 { rounds_are_covered(floor, rounds, (n - 1) as nat, i, k); }
}

// LAW: the bounds that an opened Beacon is replayed under are never narrower than what a keeper signed.
fn no_signed_bound_shrinks(floor: ClockBounds, rounds: &[IdleRound], i: usize, k: usize) {
    let Some(bounds) = signed_bounds(floor, rounds) else { return; };
    if i >= rounds.len() || k >= rounds[i].stamps.stamps.len() { return; }
    proof { rounds_are_covered(floor, rounds@, rounds@.len(), i as int, k as int); }
    assert(covers(bounds, rounds@[i as int].stamps.stamps@[k as int].clock_bounds));
}

}
