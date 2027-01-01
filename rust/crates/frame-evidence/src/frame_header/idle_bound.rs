//! When an idle Beacon stands, and which time it proves.
//!
//! The Beacon at a position says two things. No keeper of its fresh round had accepted that position yet, so whatever the log
//! holds from there on is later than the round. And the time is the latest that one of its rounds proves, each already widened
//! by the bounds that its keepers signed. Whether the signatures of a round hold is Logkeeper's answer, not this file's.
//! The Verus area is `idle_bound`.

#![allow(unexpected_cfgs)]

use {rtdb_domain::lapse::{ClockBounds, SafeLowerBound}, logkeeper_contract::{Lsn, PositionState, SegmentId, SignedPosition, ZERO_NONCE}};

use super::idle::IdleRound;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an earlier append round proves, after Logkeeper checked its signatures.
pub struct Folded {
    pub through: Lsn,
    pub segment: SegmentId,
    pub bound: SafeLowerBound,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Nobody chose a nonce for this round, so it can be a replay. It then says "no earlier than" and nothing from above.
pub open spec fn unasked(nonce: Option<[u8; 32]>) -> bool {
    nonce matches Some(nonce) ==> nonce@ == ZERO_NONCE@
}

/// Two keepers that name one position name one chain there. Else a segment has two histories.
pub open spec fn agree(one: SignedPosition, other: SignedPosition) -> bool {
    one.accepted.0 == other.accepted.0 ==> one.chain@ == other.chain@
}

/// No vote of the one round contradicts a vote of the other. Votes for two positions do not: the later one is of a longer
/// history.
pub open spec fn joined(one: IdleRound, other: IdleRound) -> bool {
    one.stamps.segment == other.stamps.segment ==>
        forall|i: int, j: int| 0 <= i < one.stamps.stamps@.len() && 0 <= j < other.stamps.stamps@.len()
            ==> agree(#[trigger] one.stamps.stamps@[i], #[trigger] other.stamps.stamps@[j])
}

/// Every segment has one history in all rounds of a Beacon together.
pub open spec fn one_history(rounds: Seq<IdleRound>) -> bool {
    forall|a: int, b: int| 0 <= a < rounds.len() && 0 <= b < rounds.len() ==> #[trigger] joined(rounds[a], rounds[b])
}

proof fn joined_both_ways(one: IdleRound, other: IdleRound)
    requires joined(one, other),
    ensures joined(other, one),
{
    if one.stamps.segment == other.stamps.segment {
        assert forall|i: int, j: int| 0 <= i < other.stamps.stamps@.len() && 0 <= j < one.stamps.stamps@.len()
            implies agree(#[trigger] other.stamps.stamps@[i], #[trigger] one.stamps.stamps@[j]) by {
            assert(agree(one.stamps.stamps@[j], other.stamps.stamps@[i]));
        }
    }
}

pub open spec fn before(vote: SignedPosition, at: Lsn) -> bool { vote.accepted.0 < at.0 }

/// One vote of an append through `through`, which the position `at` follows.
pub open spec fn holds(vote: SignedPosition, through: Lsn, at: Lsn) -> bool {
    through.0 <= vote.accepted.0 && before(vote, at) && vote.nonce@ == ZERO_NONCE@ && vote.state is Open
}

/// A round that was asked for the position `at`, before any of its keepers had accepted it.
pub open spec fn fresh(round: IdleRound, at: Lsn) -> bool {
    &&& round.through.0 == at.0 && !unasked(round.stamps.nonce)
    &&& forall|i: int| 0 <= i < round.stamps.stamps@.len() ==> before(#[trigger] round.stamps.stamps@[i], at)
}

/// The acknowledgement of an append before the position `at`.
pub open spec fn appended(round: IdleRound, at: Lsn) -> bool {
    &&& round.through.0 < at.0 && unasked(round.stamps.nonce)
    &&& forall|i: int| 0 <= i < round.stamps.stamps@.len() ==> holds(#[trigger] round.stamps.stamps@[i], round.through, at)
}

/// The rounds of a Beacon at `at`: the appends before it, and at the end the one that was asked for it.
pub open spec fn whole(rounds: Seq<IdleRound>, at: Lsn) -> bool {
    &&& rounds.len() > 0 && fresh(rounds.last(), at) && one_history(rounds)
    &&& forall|i: int| 0 <= i < rounds.len() - 1 ==> appended(#[trigger] rounds[i], at)
}

/// The latest time that the fresh round and the first `n` append rounds prove.
#[verifier::opaque]
pub open spec fn latest(asked: SafeLowerBound, rounds: Seq<Folded>, n: nat) -> i64
    decreases n,
{
    if n == 0 {
        asked.floor()
    } else {
        let earlier = latest(asked, rounds, (n - 1) as nat);
        if rounds[n - 1].bound.floor() > earlier { rounds[n - 1].bound.floor() } else { earlier }
    }
}

/// The bounds that cover those of the same rounds, and no more.
#[verifier::opaque]
pub open spec fn widest(asked: SafeLowerBound, rounds: Seq<Folded>, n: nat) -> ClockBounds
    decreases n,
{
    if n == 0 { asked.policy() } else { widest(asked, rounds, (n - 1) as nat).joined(rounds[n - 1].bound.policy()) }
}

/// The append round `i` stands at its place: before the Beacon, behind the round before it, and on a segment whose
/// membership the Beacon names.
pub open spec fn stands(rounds: Seq<Folded>, i: int, own: SegmentId, at: Lsn, older: Seq<SegmentId>) -> bool {
    &&& rounds[i].through.0 < at.0
    &&& i > 0 ==> rounds[i - 1].through.0 < rounds[i].through.0
    &&& rounds[i].segment == own || older.contains(rounds[i].segment)
    &&& rounds[i].bound.policy().stands()
}

/// The Beacon names no membership that it does not need.
pub open spec fn needed(segment: SegmentId, own: SegmentId, rounds: Seq<Folded>) -> bool {
    segment != own && exists|i: int| 0 <= i < rounds.len() && #[trigger] rounds[i].segment == segment
}

pub open spec fn in_order(own: SegmentId, at: Lsn, older: Seq<SegmentId>, rounds: Seq<Folded>) -> bool {
    &&& forall|i: int| 0 <= i < rounds.len() ==> #[trigger] stands(rounds, i, own, at, older)
    &&& forall|j: int| 0 <= j < older.len() ==> #[trigger] needed(older[j], own, rounds)
}

/// The clock bounds that a keeper signed, field by field as RTDB's policy.
pub open spec fn of_keeper(bounds: logkeeper_law::ClockBounds) -> ClockBounds {
    ClockBounds { max_behind_us: bounds.max_behind_us, max_ahead_us: bounds.max_ahead_us, max_rate_ppm: bounds.max_rate_ppm }
}

/// The bounds of the first `n` votes, joined to `floor`.
#[verifier::opaque]
pub open spec fn votes_widen(floor: ClockBounds, votes: Seq<SignedPosition>, n: nat) -> ClockBounds
    decreases n,
{
    if n == 0 { floor } else { votes_widen(floor, votes, (n - 1) as nat).joined(of_keeper(votes[n - 1].clock_bounds)) }
}

#[verifier::opaque]
pub open spec fn rounds_widen(floor: ClockBounds, rounds: Seq<IdleRound>, n: nat) -> ClockBounds
    decreases n,
{
    if n == 0 {
        floor
    } else {
        let votes = rounds[n - 1].stamps.stamps@;
        votes_widen(rounds_widen(floor, rounds, (n - 1) as nat), votes, votes.len())
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one@ == other@)))]
fn same(one: &[u8; 32], other: &[u8; 32]) -> bool {
    let same = *one == *other;
    #[cfg(verus_keep_ghost)]
    proof! {
        if one@ == other@ { assert(*one =~= *other); }
        if vstd::std_specs::cmp::PartialEqSpec::eq_spec(one, other) { assert(one@ =~= other@); }
    }
    same
}

/// Whether the number of votes in an idle round is at least one and at most `max_members`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (1 <= count && count <= max_members)))]
pub(super) fn vote_count_valid(count: usize, max_members: usize) -> bool {
    1 <= count && count <= max_members
}

/// Whether a predecessor segment id in an idle tail is distinct from `own` and strictly greater than `previous`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (next != own && match previous { Some(prev) => prev < next, None => true }),
))]
pub(super) fn strictly_ascending_segment(previous: Option<u128>, next: u128, own: u128) -> bool {
    if next == own {
        return false;
    }
    match previous {
        Some(prev) => prev < next,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unasked(*nonce)))]
fn is_unasked(nonce: &Option<[u8; 32]>) -> bool {
    match nonce {
        Some(nonce) => same(nonce, &ZERO_NONCE),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fresh(*round, at)))]
fn is_fresh(round: &IdleRound, at: Lsn) -> bool {
    if round.through.0 != at.0 || is_unasked(&round.stamps.nonce) { return false; }
    let votes = &round.stamps.stamps;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= votes@.len(), votes@ == round.stamps.stamps@,
            round.through.0 == at.0, !unasked(round.stamps.nonce),
            forall|k: int| 0 <= k < i ==> before(#[trigger] votes@[k], at),
        decreases votes@.len() - i,
    ))]
    while i < votes.len() {
        if votes[i].accepted.0 >= at.0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!before(round.stamps.stamps@[i as int], at)); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == appended(*round, at)))]
fn is_append(round: &IdleRound, at: Lsn) -> bool {
    if round.through.0 >= at.0 || !is_unasked(&round.stamps.nonce) { return false; }
    let votes = &round.stamps.stamps;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= votes@.len(), votes@ == round.stamps.stamps@,
            round.through.0 < at.0, unasked(round.stamps.nonce),
            forall|k: int| 0 <= k < i ==> holds(#[trigger] votes@[k], round.through, at),
        decreases votes@.len() - i,
    ))]
    while i < votes.len() {
        let vote = &votes[i];
        if vote.accepted.0 < round.through.0 || vote.accepted.0 >= at.0 || !same(&vote.nonce, &ZERO_NONCE)
            || !matches!(vote.state, PositionState::Open)
        {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!holds(round.stamps.stamps@[i as int], round.through, at)); }
            return false;
        }
        i += 1;
    }
    true
}

/// A vote of each round that name one position and not one chain. Every pair is compared, because a vote for another position
/// may stand between the two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) == joined(*one, *other),
    out matches Some((i, j)) ==> {
        &&& one.stamps.segment == other.stamps.segment && i < one.stamps.stamps@.len() && j < other.stamps.stamps@.len()
        &&& !agree(one.stamps.stamps@[i as int], other.stamps.stamps@[j as int])
    },
))]
fn crossing(one: &IdleRound, other: &IdleRound) -> Option<(usize, usize)> {
    if one.stamps.segment.0 != other.stamps.segment.0 { return None; }
    let (votes, others) = (&one.stamps.stamps, &other.stamps.stamps);
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= votes@.len(), votes@ == one.stamps.stamps@, others@ == other.stamps.stamps@,
            one.stamps.segment == other.stamps.segment,
            forall|k: int, m: int| 0 <= k < i && 0 <= m < others@.len() ==> agree(#[trigger] votes@[k], #[trigger] others@[m]),
        decreases votes@.len() - i,
    ))]
    while i < votes.len() {
        let vote = &votes[i];
        let mut j = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                j <= others@.len(), i < votes@.len(), *vote == votes@[i as int],
                votes@ == one.stamps.stamps@, others@ == other.stamps.stamps@, one.stamps.segment == other.stamps.segment,
                forall|m: int| 0 <= m < j ==> agree(*vote, #[trigger] others@[m]),
            decreases others@.len() - j,
        ))]
        while j < others.len() {
            if vote.accepted.0 == others[j].accepted.0 && !same(&vote.chain, &others[j].chain) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!agree(one.stamps.stamps@[i as int], other.stamps.stamps@[j as int])); }
                return Some((i, j));
            }
            j += 1;
        }
        i += 1;
    }
    None
}

/// Where a vote stands among the rounds of a Beacon.
#[derive(Clone, Copy)]
pub(super) struct Place {
    pub round: usize,
    pub vote: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stood(place: Place, rounds: Seq<IdleRound>) -> bool {
    place.round < rounds.len() && place.vote < rounds[place.round as int].stamps.stamps@.len()
}

pub(super) open spec fn standing(place: Place, rounds: Seq<IdleRound>) -> SignedPosition {
    rounds[place.round as int].stamps.stamps@[place.vote as int]
}

} // verus!

/// Two votes, from whichever rounds, that name one position of one segment and not one chain there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) == one_history(rounds@),
    out matches Some((one, other)) ==> {
        &&& stood(one, rounds@) && stood(other, rounds@)
        &&& rounds@[one.round as int].stamps.segment == rounds@[other.round as int].stamps.segment
        &&& !agree(standing(one, rounds@), standing(other, rounds@))
    },
))]
pub(super) fn two_histories(rounds: &[IdleRound]) -> Option<(Place, Place)> {
    let mut a = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            a <= rounds@.len(),
            forall|k: int, m: int| 0 <= k < a && 0 <= m < a ==> #[trigger] joined(rounds@[k], rounds@[m]),
        decreases rounds@.len() - a,
    ))]
    while a < rounds.len() {
        let mut b = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                b <= a + 1, a < rounds@.len(),
                forall|m: int| 0 <= m < b ==> #[trigger] joined(rounds@[m], rounds@[a as int]),
            decreases a + 1 - b,
        ))]
        while b <= a {
            if let Some((i, j)) = crossing(&rounds[b], &rounds[a]) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!joined(rounds@[b as int], rounds@[a as int])); }
                return Some((Place { round: b, vote: i }, Place { round: a, vote: j }));
            }
            b += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|k: int, m: int| 0 <= k < a + 1 && 0 <= m < a + 1 implies #[trigger] joined(rounds@[k], rounds@[m]) by {
                if m == a {
                    assert(joined(rounds@[k], rounds@[a as int]));
                } else if k == a {
                    assert(joined(rounds@[m], rounds@[a as int]));
                    joined_both_ways(rounds@[m], rounds@[a as int]);
                }
            }
        }
        a += 1;
    }
    None
}

/// Whether these are the rounds of a Beacon at `at`. Its signatures are not looked at here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == whole(rounds@, at)))]
pub(super) fn is_whole(rounds: &[IdleRound], at: Lsn) -> bool {
    if rounds.len() == 0 { return false; }
    let last = rounds.len() - 1;
    if !is_fresh(&rounds[last], at) { return false; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= last, last == rounds@.len() - 1, forall|k: int| 0 <= k < i ==> appended(#[trigger] rounds@[k], at),
        decreases last - i,
    ))]
    while i < last {
        if !is_append(&rounds[i], at) { return false; }
        i += 1;
    }
    two_histories(rounds).is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == among@.contains(segment)))]
fn is_named(segment: SegmentId, among: &[SegmentId]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= among@.len(), forall|k: int| 0 <= k < i ==> #[trigger] among@[k] != segment,
        decreases among@.len() - i,
    ))]
    while i < among.len() {
        if among[i].0 == segment.0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(among@[i as int] == segment); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == needed(segment, own, rounds@)))]
fn is_needed(segment: SegmentId, own: SegmentId, rounds: &[Folded]) -> bool {
    if segment.0 == own.0 { return false; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= rounds@.len(), segment != own, forall|k: int| 0 <= k < i ==> (#[trigger] rounds@[k]).segment != segment,
        decreases rounds@.len() - i,
    ))]
    while i < rounds.len() {
        if rounds[i].segment.0 == segment.0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(rounds@[i as int].segment == segment); }
            return true;
        }
        i += 1;
    }
    false
}

/// The time that the Beacon at `at` proves: the latest of its rounds, under the bounds of them all. `older` are the earlier
/// segments whose membership the Beacon names. There has to be room for a commit above the time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == {
        &&& asked.policy().stands() && in_order(own, at, older@, rounds@)
        &&& latest(asked, rounds@, rounds@.len()) < i64::MAX - 1
    },
    out matches Some(proven) ==> {
        &&& proven.floor() == latest(asked, rounds@, rounds@.len())
        &&& proven.policy() == widest(asked, rounds@, rounds@.len())
    },
))]
pub(super) fn lower_bound(
    own: SegmentId, at: Lsn, older: &[SegmentId], asked: SafeLowerBound, rounds: &[Folded],
) -> Option<SafeLowerBound> {
    let mut proven = asked.as_micros();
    let mut under = asked.clock_bounds();
    if !under.is_valid() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(latest(asked, rounds@, 0) == asked.floor()) by { reveal(latest); }
        assert(widest(asked, rounds@, 0) == asked.policy()) by { reveal(widest); }
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rounds@.len(), under.stands(),
            proven == latest(asked, rounds@, i as nat), under == widest(asked, rounds@, i as nat),
            forall|k: int| 0 <= k < i ==> #[trigger] stands(rounds@, k, own, at, older@),
        decreases rounds@.len() - i,
    ))]
    while i < rounds.len() {
        let round = &rounds[i];
        let placed = round.through.0 < at.0 && (i == 0 || rounds[i - 1].through.0 < round.through.0)
            && (round.segment.0 == own.0 || is_named(round.segment, older));
        if !placed {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!stands(rounds@, i as int, own, at, older@)); }
            return None;
        }
        let Some(wider) = under.union(round.bound.clock_bounds()) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!stands(rounds@, i as int, own, at, older@)); }
            return None;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(widest(asked, rounds@, (i + 1) as nat) == under.joined(round.bound.policy())) by { reveal(widest); }
        }
        under = wider;
        let low = round.bound.as_micros();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(latest(asked, rounds@, (i + 1) as nat) == (if low > proven { low } else { proven })) by { reveal(latest); }
        }
        if low > proven { proven = low; }
        i += 1;
    }
    let mut j = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant j <= older@.len(), forall|k: int| 0 <= k < j ==> #[trigger] needed(older@[k], own, rounds@),
        decreases older@.len() - j,
    ))]
    while j < older.len() {
        if !is_needed(older[j], own, rounds) { return None; }
        j += 1;
    }
    if proven >= i64::MAX - 1 { return None; }
    SafeLowerBound::from_widened(proven, under)
}

/// RTDB's form of the clock bounds that a keeper signed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == of_keeper(bounds)))]
pub(super) fn rtdb_bounds(bounds: logkeeper_law::ClockBounds) -> ClockBounds {
    ClockBounds { max_behind_us: bounds.max_behind_us, max_ahead_us: bounds.max_ahead_us, max_rate_ppm: bounds.max_rate_ppm }
}

/// The bounds of the floor and of every signature in `rounds`, together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bounds) ==> bounds.stands() && bounds == rounds_widen(floor, rounds@, rounds@.len()),
    (out is Some) == {
        &&& floor.stands()
        &&& exists|i: int| 0 <= i < rounds@.len() && (#[trigger] rounds@[i]).stamps.stamps@.len() > 0
        &&& forall|i: int, k: int| 0 <= i < rounds@.len() && 0 <= k < rounds@[i].stamps.stamps@.len()
            ==> of_keeper((#[trigger] rounds@[i].stamps.stamps@[k]).clock_bounds).stands()
    },
))]
pub(super) fn signed_bounds(floor: ClockBounds, rounds: &[IdleRound]) -> Option<ClockBounds> {
    if !floor.is_valid() { return None; }
    let mut under = floor;
    let mut signed = false;
    #[cfg(verus_keep_ghost)]
    proof! { assert(rounds_widen(floor, rounds@, 0) == floor) by { reveal(rounds_widen); } }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rounds@.len(), floor.stands(), under.stands(), under == rounds_widen(floor, rounds@, i as nat),
            signed == (exists|m: int| 0 <= m < i && (#[trigger] rounds@[m]).stamps.stamps@.len() > 0),
            forall|m: int, k: int| 0 <= m < i && 0 <= k < rounds@[m].stamps.stamps@.len()
                ==> of_keeper((#[trigger] rounds@[m].stamps.stamps@[k]).clock_bounds).stands(),
        decreases rounds@.len() - i,
    ))]
    while i < rounds.len() {
        let votes = &rounds[i].stamps.stamps;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost start = under; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(votes_widen(start, votes@, 0) == start) by { reveal(votes_widen); } }
        let mut k = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                k <= votes@.len(), i < rounds@.len(), votes@ == rounds@[i as int].stamps.stamps@,
                under.stands(), under == votes_widen(start, votes@, k as nat),
                forall|n: int| 0 <= n < k ==> of_keeper((#[trigger] votes@[n]).clock_bounds).stands(),
            decreases votes@.len() - k,
        ))]
        while k < votes.len() {
            let Some(wider) = under.union(rtdb_bounds(votes[k].clock_bounds)) else {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!of_keeper(rounds@[i as int].stamps.stamps@[k as int].clock_bounds).stands()); }
                return None;
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(votes_widen(start, votes@, (k + 1) as nat) == under.joined(of_keeper(votes@[k as int].clock_bounds))) by {
                    reveal(votes_widen);
                }
            }
            under = wider;
            k += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if votes@.len() > 0 { assert(rounds@[i as int].stamps.stamps@.len() > 0); }
            assert(under == rounds_widen(floor, rounds@, (i + 1) as nat)) by { reveal(rounds_widen); }
        }
        if !votes.is_empty() { signed = true; }
        i += 1;
    }
    if signed { Some(under) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (valid && whole(rounds@, at)),
))]
pub(crate) fn idle_input(valid: bool, rounds: &[IdleRound], at: Lsn) -> bool {
    valid && is_whole(rounds, at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> actual == asserted,
))]
pub(crate) fn proven_time(actual: i64, asserted: i64) -> bool {
    actual == asserted
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{IdentitySignature, KeeperId, Stamps, StoreIncarnation};

    use super::*;

    fn vote(keeper: u128, accepted: u64, chain: u8) -> SignedPosition {
        SignedPosition {
            keeper: KeeperId(keeper), store: StoreIncarnation(keeper), state: PositionState::Open, accepted: Lsn(accepted),
            chain: [chain; 32], at_us: 1, clock_bounds: super::super::idle::keeper_bounds(ClockBounds::EXACT), nonce: ZERO_NONCE,
            signature: IdentitySignature::new(logkeeper_contract::SignerCredential::CertChain(vec![vec![1]]), 0x0403, vec![1]).unwrap(),
        }
    }

    fn round(segment: u128, through: u64, nonce: Option<[u8; 32]>, votes: &[(u64, u8)]) -> IdleRound {
        let stamps = votes.iter().zip(1..).map(|(&(accepted, chain), keeper)| {
            SignedPosition { nonce: nonce.unwrap_or(ZERO_NONCE), ..vote(keeper, accepted, chain) }
        }).collect();
        IdleRound { through: Lsn(through), stamps: Stamps { segment: SegmentId(segment), nonce, stamps } }
    }

    fn append(votes: &[(u64, u8)]) -> IdleRound { round(1, 5, None, votes) }

    fn asked(votes: &[(u64, u8)]) -> IdleRound { round(1, 9, Some([3; 32]), votes) }

    fn named(rounds: &[IdleRound]) -> Option<[(u64, [u8; 32]); 2]> {
        two_histories(rounds).map(|(one, other)| [one, other].map(|at| {
            let vote = &rounds[at.round].stamps.stamps[at.vote];
            (vote.accepted.0, vote.chain)
        }))
    }

    #[test]
    fn two_histories_of_a_segment_are_refused_in_every_order_of_the_votes() {
        let (a, b, c, late) = ((5, 0xa), (5, 0xb), (6, 0xc), asked(&[(7, 0xd), (7, 0xd)]));
        for votes in [[a, c, b], [a, b, c], [c, a, b], [b, c, a], [b, a, c], [c, b, a]] {
            let rounds = [append(&votes), late.clone()];
            assert!(!is_whole(&rounds, Lsn(9)), "{votes:?}");
            let [one, other] = named(&rounds).expect("both votes are named");
            assert_eq!((one.0, other.0), (5, 5), "{votes:?}");
            assert_ne!(one.1, other.1, "{votes:?}");
        }
        for votes in [[a, c, a], [a, a, c], [c, a, a]] {
            assert!(is_whole(&[append(&votes), late.clone()], Lsn(9)), "{votes:?}");
        }
        assert!(!is_append(&append(&[a, c, a]), Lsn(6)));
    }

    #[test]
    fn two_rounds_split_a_history_where_they_name_one_position_and_not_where_the_later_one_is_longer() {
        let (a, b, c) = ((5, 0xa), (5, 0xb), (6, 0xc));
        // The fresh round alone, the fresh one against an append, and two appends.
        for rounds in [
            vec![asked(&[a, b])],
            vec![append(&[a, a]), asked(&[c, b])],
            vec![append(&[a, a]), round(1, 6, None, &[c, c]), asked(&[(6, 0xd), (7, 0xe)])],
            vec![round(1, 4, None, &[a, a]), append(&[c, b]), asked(&[c, c])],
        ] {
            assert!(!is_whole(&rounds, Lsn(9)), "{rounds:?}");
            let [one, other] = named(&rounds).expect("both votes are named");
            assert!(one.0 == other.0 && one.1 != other.1, "{rounds:?}");
        }
        for rounds in [
            vec![append(&[a, a]), asked(&[c, c])],
            vec![append(&[a, c]), asked(&[a, (8, 0xe)])],
            // Another segment has a history of its own.
            vec![round(2, 5, None, &[b, b]), asked(&[a, a])],
        ] {
            assert!(is_whole(&rounds, Lsn(9)), "{rounds:?}");
            assert_eq!(named(&rounds), None);
        }
    }
}
