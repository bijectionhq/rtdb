//! Which round a reader of a whole cell runs next: one that discovers its pools, or one that follows the known ones.
//!
//! One round runs at a time, because both change what is known of the pools. A kind that falls due during a round runs
//! after it, once, however often it fell due. Where both wait, the kind that did not run last goes first, so neither one
//! keeps the other waiting for more than a round.
//!
//! `verification/verus/cell_rounds` proves the step, and `verification/tla/Rounds` checks that neither kind starves, over
//! the transitions that this file is run for.

#![allow(unexpected_cfgs)]

#[path = "rounds_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rounds_step;

use rtdb_effects::actor::contract::{ActorCore, Law};
#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Round {
    /// Read which pools the cell has, and follow those that are new or not completely known.
    Discover,
    /// Follow every known pool.
    Follow,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rounds {
    Resting,
    /// `round` runs, and the kinds that fell due since are kept.
    Running { round: Round, discover: bool, follow: bool },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RoundNews {
    Due(Round),
    Ended,
}

#[cfg(not(verus_keep_ghost))]
impl Law<RoundNews, Round> for Rounds {}

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

    impl Rounds {
        pub(super) open spec fn runs(self) -> nat { if self is Running { 1 } else { 0 } }

        /// Whether a round of the kind `round` is kept for later.
        pub(super) open spec fn keeps(self, round: Round) -> bool {
            self matches Rounds::Running { discover, follow, .. } && (if round is Discover { discover } else { follow })
        }
    }

    impl Law<RoundNews, Round> for Rounds {
        closed spec fn holds(&self, running: Multiset<Round>) -> bool { running.len() == self.runs() }

        closed spec fn arrives(message: RoundNews) -> bool { message is Due }

        closed spec fn answers(effect: Round, message: RoundNews) -> bool { message is Ended }
    }

    pub(super) proof fn one_round(rounds: &Rounds, running: Multiset<Round>)
        requires rounds.holds(running),
        ensures running.len() <= 1,
    {
    }

    pub(super) proof fn nothing_runs_at_first(rounds: &Rounds)
        requires rounds is Resting,
        ensures rounds.holds(Multiset::empty()),
    {
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Rounds {
    /// The next state, and the round that starts.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            news is Due ==> out.0.runs() == self.runs() + (if out.1 is Some { 1nat } else { 0nat }),
            news is Ended && self.runs() == 1 ==> out.0.runs() == (if out.1 is Some { 1nat } else { 0nat }),
            news matches RoundNews::Due(round) ==> out.1 == Some(round) || out.0.keeps(round),
            news matches RoundNews::Due(due) ==> (self matches Rounds::Running { round, discover, follow }
                ==> out.0 == (Rounds::Running {
                    round,
                    discover: discover || due is Discover,
                    follow: follow || due is Follow,
                }) && out.1 is None),
            out.1 matches Some(start) ==> (out.0 matches Rounds::Running { round, .. } && round == start),
            news is Ended ==> forall|round: Round| #[trigger] self.keeps(round) ==> out.1 == Some(round) || out.0.keeps(round),
            news is Ended ==> (self matches Rounds::Running { round, .. }
                ==> forall|other: Round| other != round && #[trigger] self.keeps(other) ==> out.1 == Some(other)),
    ))]
    fn turn(self, news: RoundNews) -> (Self, Option<Round>) {
        match (self, news) {
            (Self::Resting, RoundNews::Due(Round::Discover)) => Self::starting(Round::Discover, false, false),
            (Self::Resting, RoundNews::Due(Round::Follow)) => Self::starting(Round::Follow, false, false),
            (Self::Resting, RoundNews::Ended) => (Self::Resting, None),
            (Self::Running { round, discover: _, follow }, RoundNews::Due(Round::Discover)) => {
                (Self::Running { round, discover: true, follow }, None)
            }
            (Self::Running { round, discover, follow: _ }, RoundNews::Due(Round::Follow)) => {
                (Self::Running { round, discover, follow: true }, None)
            }
            (Self::Running { round: Round::Discover, discover, follow: true }, RoundNews::Ended) => {
                Self::starting(Round::Follow, discover, false)
            }
            (Self::Running { round: Round::Discover, discover: true, follow: false }, RoundNews::Ended) => {
                Self::starting(Round::Discover, false, false)
            }
            (Self::Running { round: Round::Follow, discover: true, follow }, RoundNews::Ended) => {
                Self::starting(Round::Discover, false, follow)
            }
            (Self::Running { round: Round::Follow, discover: false, follow: true }, RoundNews::Ended) => {
                Self::starting(Round::Follow, false, false)
            }
            (Self::Running { round: _, discover: false, follow: false }, RoundNews::Ended) => (Self::Resting, None),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.0 == (Rounds::Running { round, discover, follow }), out.1 == Some(round),
    ))]
    fn starting(round: Round, discover: bool, follow: bool) -> (Self, Option<Round>) {
        match round {
            Round::Discover => (Self::Running { round: Round::Discover, discover, follow }, Some(Round::Discover)),
            Round::Follow => (Self::Running { round: Round::Follow, discover, follow }, Some(Round::Follow)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ActorCore<RoundNews, Round> for Rounds {
    fn step(self, message: RoundNews) -> (Self, Vec<Round>) {
        let (next, starts) = self.turn(message);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost begins = starts is Some;
            let ghost expected = rounds_step::effects(starts);
        }
        let started = rounds_step::started(starts);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(started@ == expected);
            assert(started@.len() == (if begins { 1nat } else { 0nat }));
            assert(started@.to_multiset().len() == started@.len());
            assert forall|running: Multiset<Round>| #[trigger] self.holds(running) && Self::arrives(message)
                implies next.holds(running.add(started@.to_multiset())) by {}
            assert forall|running: Multiset<Round>, done: Round|
                #[trigger] self.holds(running) && running.count(done) > 0 && #[trigger] Self::answers(done, message)
                implies next.holds(running.remove(done).add(started@.to_multiset())) by {
                assert(running.count(done) <= running.len());
                assert(Multiset::singleton(done).subset_of(running));
            }
        }
        (next, started)
    }
}

#[cfg(test)]
mod tests;
