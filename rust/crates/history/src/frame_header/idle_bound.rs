//! When an idle Beacon stands, and which time it proves.
//!
//! The Beacon at a position says two things. No keeper of its fresh round had accepted that position yet, so whatever the log
//! holds from there on is later than the round. And the time is the latest that one of its rounds proves, each already widened
//! by the bounds that its keepers signed. Whether the signatures of a round hold is Logkeeper's answer, not this file's.
//! The Verus area is `idle_bound`.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{ClockBounds, Lsn, PositionState, SafeLowerBound, SegmentId, SignedPosition, ZERO_NONCE};

use super::idle::IdleRound;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What an earlier append round proves, after Logkeeper checked its signatures.
pub struct Folded {
    pub through: Lsn,
    pub segment: SegmentId,
    pub bound: SafeLowerBound,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Nobody chose a nonce for this round, so it can be a replay. It then says "no earlier than" and nothing from above.
pub open spec fn unasked(nonce: Option<[u8; 32]>) -> bool {
    nonce matches Some(nonce) ==> nonce@ == ZERO_NONCE@
}

/// Two keepers that name one position name one chain there. Else a segment has two histories.
pub open spec fn agree(one: SignedPosition, other: SignedPosition) -> bool {
    one.accepted.0 == other.accepted.0 ==> one.chain@ == other.chain@
}

pub open spec fn one_history(votes: Seq<SignedPosition>) -> bool {
    forall|i: int, j: int| 0 <= i < votes.len() && 0 <= j < votes.len() ==> agree(#[trigger] votes[i], #[trigger] votes[j])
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

/// The acknowledgement of an append before the position `at`, on one history.
pub open spec fn appended(round: IdleRound, at: Lsn) -> bool {
    &&& round.through.0 < at.0 && unasked(round.stamps.nonce)
    &&& forall|i: int| 0 <= i < round.stamps.stamps@.len() ==> holds(#[trigger] round.stamps.stamps@[i], round.through, at)
    &&& one_history(round.stamps.stamps@)
}

/// The latest time that the fresh round and the first `n` append rounds prove.
pub open spec fn latest(asked: SafeLowerBound, rounds: Seq<Folded>, n: nat) -> i64
    decreases n,
{
    if n == 0 {
        asked.at()
    } else {
        let earlier = latest(asked, rounds, (n - 1) as nat);
        if rounds[n - 1].bound.at() > earlier { rounds[n - 1].bound.at() } else { earlier }
    }
}

/// The bounds that cover those of the same rounds, and no more.
pub open spec fn widest(asked: SafeLowerBound, rounds: Seq<Folded>, n: nat) -> ClockBounds
    decreases n,
{
    if n == 0 { asked.under() } else { widest(asked, rounds, (n - 1) as nat).merged(rounds[n - 1].bound.under()) }
}

/// The append round `i` stands at its place: before the Beacon, behind the round before it, and on a segment whose
/// membership the Beacon names.
pub open spec fn stands(rounds: Seq<Folded>, i: int, own: SegmentId, at: Lsn, older: Seq<SegmentId>) -> bool {
    &&& rounds[i].through.0 < at.0
    &&& i > 0 ==> rounds[i - 1].through.0 < rounds[i].through.0
    &&& rounds[i].segment == own || older.contains(rounds[i].segment)
    &&& rounds[i].bound.under().valid()
}

/// The Beacon names no membership that it does not need.
pub open spec fn needed(segment: SegmentId, own: SegmentId, rounds: Seq<Folded>) -> bool {
    segment != own && exists|i: int| 0 <= i < rounds.len() && #[trigger] rounds[i].segment == segment
}

pub open spec fn in_order(own: SegmentId, at: Lsn, older: Seq<SegmentId>, rounds: Seq<Folded>) -> bool {
    &&& forall|i: int| 0 <= i < rounds.len() ==> #[trigger] stands(rounds, i, own, at, older)
    &&& forall|j: int| 0 <= j < older.len() ==> #[trigger] needed(older[j], own, rounds)
}

/// The bounds of the first `n` votes, joined to `floor`.
pub open spec fn votes_widen(floor: ClockBounds, votes: Seq<SignedPosition>, n: nat) -> ClockBounds
    decreases n,
{
    if n == 0 { floor } else { votes_widen(floor, votes, (n - 1) as nat).merged(votes[n - 1].clock_bounds) }
}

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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (one@ == other@)))]
fn same(one: &[u8; 32], other: &[u8; 32]) -> bool {
    let same = *one == *other;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { if one@ == other@ { assert(*one =~= *other); } }
    same
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == unasked(*nonce)))]
fn is_unasked(nonce: &Option<[u8; 32]>) -> bool {
    match nonce {
        Some(nonce) => same(nonce, &ZERO_NONCE),
        None => true,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == fresh(*round, at)))]
pub(super) fn is_fresh(round: &IdleRound, at: Lsn) -> bool {
    if round.through.0 != at.0 || is_unasked(&round.stamps.nonce) { return false; }
    let votes = &round.stamps.stamps;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= votes@.len(), votes@ == round.stamps.stamps@,
            round.through.0 == at.0, !unasked(round.stamps.nonce),
            forall|k: int| 0 <= k < i ==> before(#[trigger] votes@[k], at),
        decreases votes@.len() - i,
    ))]
    while i < votes.len() {
        if votes[i].accepted.0 >= at.0 {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(!before(round.stamps.stamps@[i as int], at)); }
            return false;
        }
        i += 1;
    }
    true
}

/// Two votes that name one position and not one chain. Every pair is compared, because a vote for another position may stand
/// between the two.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    (out is None) == one_history(votes@),
    out matches Some((one, other)) ==> one < other < votes@.len() && !agree(votes@[one as int], votes@[other as int]),
))]
pub(super) fn two_histories(votes: &[SignedPosition]) -> Option<(usize, usize)> {
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= votes@.len(),
            forall|k: int, m: int| 0 <= k < i && 0 <= m < i ==> agree(#[trigger] votes@[k], #[trigger] votes@[m]),
        decreases votes@.len() - i,
    ))]
    while i < votes.len() {
        let vote = &votes[i];
        let mut j = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                j <= i, i < votes@.len(), *vote == votes@[i as int],
                forall|k: int| 0 <= k < j ==> agree(#[trigger] votes@[k], *vote),
            decreases i - j,
        ))]
        while j < i {
            if votes[j].accepted.0 == vote.accepted.0 && !same(&votes[j].chain, &vote.chain) {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(!agree(votes@[j as int], votes@[i as int])); }
                return Some((j, i));
            }
            j += 1;
        }
        i += 1;
    }
    None
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == appended(*round, at)))]
pub(super) fn is_append(round: &IdleRound, at: Lsn) -> bool {
    if round.through.0 >= at.0 || !is_unasked(&round.stamps.nonce) { return false; }
    let votes = &round.stamps.stamps;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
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
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(!holds(round.stamps.stamps@[i as int], round.through, at)); }
            return false;
        }
        i += 1;
    }
    two_histories(votes.as_slice()).is_none()
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == among@.contains(segment)))]
fn is_named(segment: SegmentId, among: &[SegmentId]) -> bool {
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant i <= among@.len(), forall|k: int| 0 <= k < i ==> #[trigger] among@[k] != segment,
        decreases among@.len() - i,
    ))]
    while i < among.len() {
        if among[i].0 == segment.0 {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(among@[i as int] == segment); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == needed(segment, own, rounds@)))]
fn is_needed(segment: SegmentId, own: SegmentId, rounds: &[Folded]) -> bool {
    if segment.0 == own.0 { return false; }
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant i <= rounds@.len(), segment != own, forall|k: int| 0 <= k < i ==> (#[trigger] rounds@[k]).segment != segment,
        decreases rounds@.len() - i,
    ))]
    while i < rounds.len() {
        if rounds[i].segment.0 == segment.0 {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(rounds@[i as int].segment == segment); }
            return true;
        }
        i += 1;
    }
    false
}

/// The time that the Beacon at `at` proves: the latest of its rounds, under the bounds of them all. `older` are the earlier
/// segments whose membership the Beacon names. There has to be room for a commit above the time.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    (out is Some) == {
        &&& asked.under().valid() && in_order(own, at, older@, rounds@)
        &&& latest(asked, rounds@, rounds@.len()) < i64::MAX - 1
    },
    out matches Some(proven) ==> {
        &&& proven.at() == latest(asked, rounds@, rounds@.len())
        &&& proven.under() == widest(asked, rounds@, rounds@.len())
    },
))]
pub(super) fn lower_bound(
    own: SegmentId, at: Lsn, older: &[SegmentId], asked: SafeLowerBound, rounds: &[Folded],
) -> Option<SafeLowerBound> {
    let mut proven = asked.as_micros();
    let mut under = asked.clock_bounds();
    if !under.is_valid() { return None; }
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= rounds@.len(), under.valid(),
            proven == latest(asked, rounds@, i as nat), under == widest(asked, rounds@, i as nat),
            forall|k: int| 0 <= k < i ==> #[trigger] stands(rounds@, k, own, at, older@),
        decreases rounds@.len() - i,
    ))]
    while i < rounds.len() {
        let round = &rounds[i];
        let placed = round.through.0 < at.0 && (i == 0 || rounds[i - 1].through.0 < round.through.0)
            && (round.segment.0 == own.0 || is_named(round.segment, older));
        if !placed {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(!stands(rounds@, i as int, own, at, older@)); }
            return None;
        }
        let Some(wider) = under.union(round.bound.clock_bounds()) else {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(!stands(rounds@, i as int, own, at, older@)); }
            return None;
        };
        under = wider;
        let low = round.bound.as_micros();
        if low > proven { proven = low; }
        i += 1;
    }
    let mut j = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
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

/// The bounds of the floor and of every signature in `rounds`, together.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out matches Some(bounds) ==> bounds.valid() && bounds == rounds_widen(floor, rounds@, rounds@.len()),
    (out is Some) == {
        &&& floor.valid()
        &&& exists|i: int| 0 <= i < rounds@.len() && (#[trigger] rounds@[i]).stamps.stamps@.len() > 0
        &&& forall|i: int, k: int| 0 <= i < rounds@.len() && 0 <= k < rounds@[i].stamps.stamps@.len()
            ==> (#[trigger] rounds@[i].stamps.stamps@[k]).clock_bounds.valid()
    },
))]
pub(super) fn signed_bounds(floor: ClockBounds, rounds: &[IdleRound]) -> Option<ClockBounds> {
    if !floor.is_valid() { return None; }
    let mut under = floor;
    let mut signed = false;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= rounds@.len(), floor.valid(), under.valid(), under == rounds_widen(floor, rounds@, i as nat),
            signed == (exists|m: int| 0 <= m < i && (#[trigger] rounds@[m]).stamps.stamps@.len() > 0),
            forall|m: int, k: int| 0 <= m < i && 0 <= k < rounds@[m].stamps.stamps@.len()
                ==> (#[trigger] rounds@[m].stamps.stamps@[k]).clock_bounds.valid(),
        decreases rounds@.len() - i,
    ))]
    while i < rounds.len() {
        let votes = &rounds[i].stamps.stamps;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost start = under; }
        let mut k = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                k <= votes@.len(), i < rounds@.len(), votes@ == rounds@[i as int].stamps.stamps@,
                under.valid(), under == votes_widen(start, votes@, k as nat),
                forall|n: int| 0 <= n < k ==> (#[trigger] votes@[n]).clock_bounds.valid(),
            decreases votes@.len() - k,
        ))]
        while k < votes.len() {
            let Some(wider) = under.union(votes[k].clock_bounds) else {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(!rounds@[i as int].stamps.stamps@[k as int].clock_bounds.valid()); }
                return None;
            };
            under = wider;
            k += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if votes@.len() > 0 { assert(rounds@[i as int].stamps.stamps@.len() > 0); }
            assert(under == rounds_widen(floor, rounds@, (i + 1) as nat));
        }
        if !votes.is_empty() { signed = true; }
        i += 1;
    }
    if signed { Some(under) } else { None }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{IdentitySignature, KeeperId, Stamps, StoreIncarnation};

    use super::*;

    fn vote(keeper: u128, accepted: u64, chain: u8) -> SignedPosition {
        SignedPosition {
            keeper: KeeperId(keeper), store: StoreIncarnation(keeper), state: PositionState::Open, accepted: Lsn(accepted),
            chain: [chain; 32], at_us: 1, clock_bounds: ClockBounds::EXACT, nonce: ZERO_NONCE,
            signature: IdentitySignature::new(vec![vec![1]], 0x0403, vec![1]).unwrap(),
        }
    }

    fn append(votes: [(u64, u8); 3]) -> IdleRound {
        let stamps = votes.into_iter().zip(1..).map(|((accepted, chain), keeper)| vote(keeper, accepted, chain)).collect();
        IdleRound { through: Lsn(5), stamps: Stamps { segment: SegmentId(1), nonce: None, stamps } }
    }

    #[test]
    fn two_histories_of_a_segment_are_refused_in_every_order_of_the_votes() {
        let (a, b, c) = ((5, 0xa), (5, 0xb), (6, 0xc));
        for votes in [[a, c, b], [a, b, c], [c, a, b], [b, c, a], [b, a, c], [c, b, a]] {
            assert!(!is_append(&append(votes), Lsn(9)), "{votes:?}");
            let (one, other) = two_histories(&append(votes).stamps.stamps).expect("both votes are named");
            assert_eq!((votes[one].0, votes[other].0), (5, 5), "{votes:?}");
            assert_ne!(votes[one].1, votes[other].1, "{votes:?}");
        }
        for votes in [[a, c, a], [a, a, c], [c, a, a]] {
            assert!(is_append(&append(votes), Lsn(9)), "{votes:?}");
        }
        assert!(!is_append(&append([a, c, a]), Lsn(6)));
    }
}
