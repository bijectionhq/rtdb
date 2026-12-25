//! The settlement of a seat's retained claims, one after another, without its reads.
//!
//! The seat goes on only when every claim agrees with the end. The first one that does not decides what happens.
//! `verification/verus/settle_claims` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {super::settlement::judge_spec, rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

use super::settlement::{Found, Judged, Seen, judge};

/// What the settlement of one claim gave.
#[derive(Clone, Copy)]
pub struct Settled {
    /// The seat verified a quorum's reply for the packet.
    pub acknowledged: bool,
    /// The last position of the packet.
    pub last: u64,
    pub found: Found,
}

/// Why the seat doesn't go on.
#[derive(Clone, Copy)]
pub enum Disagrees {
    /// A claim and the end cannot both hold. The seat withdraws.
    Contradicts,
    /// A loss ended the segment. The seat stops.
    Fenced,
    /// A claim stays in custody.
    Unsettled,
}

/// Waits for the settlement of `claims[turn]`.
pub struct SettleClaims<'a, C> {
    claims: &'a [C],
    turn: usize,
    seen: Seen,
}

type Step<'a, C> = Next<C, SettleClaims<'a, C>, Result<(), Disagrees>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The settlement of the claim gave `settled`. It has no definition, so whatever is proved holds for every log.
pub uninterp spec fn settles<C>(claim: C, settled: Settled) -> bool;

/// A settlement of the claim was judged so.
pub open spec fn judged_so<C>(claim: C, seen: Seen, judged: Judged) -> bool {
    exists|settled: Settled| #[trigger] settles(claim, settled)
        && judge_spec(settled.acknowledged, settled.last, seen, settled.found) == judged
}

pub ghost struct Goal<C> {
    pub claims: Seq<C>,
    pub seen: Seen,
}

pub open spec fn agree_below<C>(goal: Goal<C>, turn: int) -> bool {
    forall|i: int| 0 <= i < turn && i < goal.claims.len() ==> judged_so(#[trigger] goal.claims[i], goal.seen, Judged::Agrees)
}

pub open spec fn as_judged(why: Disagrees) -> Judged {
    match why {
        Disagrees::Contradicts => Judged::Contradicts,
        Disagrees::Fenced => Judged::Fenced,
        Disagrees::Unsettled => Judged::Unsettled,
    }
}

/// Some claim was judged as `why` says.
pub open spec fn disagrees<C>(goal: Goal<C>, why: Disagrees) -> bool {
    exists|i: int| 0 <= i < goal.claims.len() && #[trigger] judged_so(goal.claims[i], goal.seen, as_judged(why))
}

/// What a true settlement of the claim `turn` adds to what is known of the claims before it.
proof fn one_more<C>(goal: Goal<C>, turn: int, settled: Settled, judged: Judged)
    requires
        0 <= turn < goal.claims.len(),
        settles(goal.claims[turn], settled),
        judged == judge_spec(settled.acknowledged, settled.last, goal.seen, settled.found),
        agree_below(goal, turn),
    ensures
        judged is Agrees ==> agree_below(goal, turn + 1),
        judged is Contradicts ==> disagrees(goal, Disagrees::Contradicts),
        judged is Fenced ==> disagrees(goal, Disagrees::Fenced),
        judged is Unsettled ==> disagrees(goal, Disagrees::Unsettled),
{
    assert(judged_so(goal.claims[turn], goal.seen, judged));
    match judged {
        Judged::Agrees => {}
        Judged::Contradicts => assert(judged_so(goal.claims[turn], goal.seen, as_judged(Disagrees::Contradicts))),
        Judged::Fenced => assert(judged_so(goal.claims[turn], goal.seen, as_judged(Disagrees::Fenced))),
        Judged::Unsettled => assert(judged_so(goal.claims[turn], goal.seen, as_judged(Disagrees::Unsettled))),
    }
}

impl<'a, C> SettleClaims<'a, C> {
    #[verifier::type_invariant]
    closed spec fn at_a_claim(self) -> bool { self.turn < self.claims@.len() && self.claims@.len() <= usize::MAX }
}

impl<'a, C: Copy> Law<C, Settled, Result<(), Disagrees>> for SettleClaims<'a, C> {
    type Goal = Goal<C>;

    closed spec fn goal(&self) -> Goal<C> { Goal { claims: self.claims@, seen: self.seen } }

    closed spec fn awaits(&self, request: C) -> bool {
        &&& self.turn < self.claims@.len() && request == self.claims@[self.turn as int]
        &&& agree_below(Goal { claims: self.claims@, seen: self.seen }, self.turn as int)
    }

    open spec fn answers(request: C, answer: Settled) -> bool { settles(request, answer) }

    open spec fn meets(goal: Goal<C>, end: Result<(), Disagrees>) -> bool {
        match end {
            Ok(()) => agree_below(goal, goal.claims.len() as int),
            Err(why) => disagrees(goal, why),
        }
    }

    closed spec fn left(&self) -> (nat, nat) { ((self.claims@.len() - self.turn) as nat, 0) }
}

}

/// Goes to the claim `turn`, or ends behind the last one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Next::Ask(_, next) ==> next.turn == turn && next.claims@ == claims@,
        agree_below(Goal { claims: claims@, seen }, turn as int)
            ==> leads::<C, Settled, Result<(), Disagrees>, SettleClaims<'a, C>>(out, Goal { claims: claims@, seen }),
))]
fn from<'a, C: Copy>(claims: &'a [C], turn: usize, seen: Seen) -> Step<'a, C> {
    if turn >= claims.len() { return Next::Done(Ok(())); }
    Next::Ask(claims[turn], SettleClaims { claims, turn, seen })
}

/// Starts with the first of `claims`, whose settlements are all read as `seen` says.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<C, Settled, Result<(), Disagrees>, SettleClaims<'a, C>>(out, Goal { claims: claims@, seen }),
))]
pub fn begin<'a, C: Copy>(claims: &'a [C], seen: Seen) -> Step<'a, C> { from(claims, 0, seen) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'a, C: Copy> Plan<C, Settled, Result<(), Disagrees>> for SettleClaims<'a, C> {
    fn step(self, answer: Settled) -> Step<'a, C> {
        let judged = judge(answer.acknowledged, answer.last, self.seen, answer.found);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            use_type_invariant(&self);
            let goal = Goal { claims: self.claims@, seen: self.seen };
            let turn = self.turn as int;
            if settles(goal.claims[turn], answer) && agree_below(goal, turn) { one_more(goal, turn, answer, judged); }
        }
        match judged {
            Judged::Agrees => from(self.claims, self.turn + 1, self.seen),
            Judged::Contradicts => Next::Done(Err(Disagrees::Contradicts)),
            Judged::Fenced => Next::Done(Err(Disagrees::Fenced)),
            Judged::Unsettled => Next::Done(Err(Disagrees::Unsettled)),
        }
    }
}
