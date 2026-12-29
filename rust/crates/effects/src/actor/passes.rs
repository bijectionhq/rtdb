//! One pass at a time over work that falls due: when a pass starts, and when none starts any more.
//!
//! A pass takes up everything that is due when it starts. So what falls due during a pass needs one more pass after it,
//! however often it is reported, and never a second one beside it. After a stop the running pass goes on to its end and
//! no other starts.
//!
//! `verification/verus/actor_passes` proves the step, and `verification/tla/Passes` checks that reported work is taken
//! up, over the transitions that this file is run for.

#![allow(unexpected_cfgs)]

use super::contract::{ActorCore, Law};
#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Passes {
    /// Nothing is due and no pass runs.
    Resting,
    /// A pass runs. `again`: something fell due since it started.
    Passing { again: bool },
    /// The last pass runs.
    Stopping,
    /// No pass runs, and none starts any more.
    Stopped,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PassNews {
    /// Something is due.
    Due,
    /// The running pass ended.
    Ended,
    /// Start no pass from here on.
    Stop,
}

/// Take up everything that is due now.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct StartPass;

#[cfg(not(verus_keep_ghost))]
impl Law<PassNews, StartPass> for Passes {}

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

    impl Passes {
        /// How many passes run.
        pub open spec fn runs(self) -> nat {
            if self is Passing || self is Stopping { 1 } else { 0 }
        }

        pub open spec fn ending(self) -> bool {
            self is Stopping || self is Stopped
        }
    }

    impl Law<PassNews, StartPass> for Passes {
        open spec fn holds(&self, running: Multiset<StartPass>) -> bool {
            running.len() == self.runs()
        }

        open spec fn arrives(message: PassNews) -> bool {
            message is Due || message is Stop
        }

        open spec fn answers(effect: StartPass, message: PassNews) -> bool {
            message is Ended
        }
    }
}

impl Passes {
    /// Whether a stop was told: no pass starts any more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ending()))]
    pub fn is_ending(&self) -> bool {
        match self {
            Self::Resting | Self::Passing { again: _ } => false,
            Self::Stopping | Self::Stopped => true,
        }
    }

    /// The next state, and whether a pass starts. An actor with other work beside its passes takes this turn in its own step.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !(news is Ended) ==> out.0.runs() == self.runs() + (if out.1 { 1nat } else { 0nat }),
            news is Ended && self.runs() == 1 ==> out.0.runs() == (if out.1 { 1nat } else { 0nat }),
            news is Ended && self.runs() == 0 ==> out.0 == self,
            out.1 <==> ((self is Resting && news is Due)
                || (self == (Passes::Passing { again: true }) && news is Ended)),
            (out.0 == (Passes::Passing { again: true })) <==> (self is Passing && news is Due),
            out.0.ending() <==> self.ending() || news is Stop,
            out.0.ending() ==> !out.1,
            news is Due && !self.ending() ==> out.1 || out.0 == (Passes::Passing { again: true }),
            news is Ended && self == (Passes::Passing { again: true }) ==> out.1,
    ))]
    pub fn turn(self, news: PassNews) -> (Self, bool) {
        match (self, news) {
            (Self::Resting, PassNews::Due) => (Self::Passing { again: false }, true),
            (Self::Resting, PassNews::Ended) => (Self::Resting, false),
            (Self::Resting, PassNews::Stop) => (Self::Stopped, false),
            (Self::Passing { again: _ }, PassNews::Due) => (Self::Passing { again: true }, false),
            (Self::Passing { again: true }, PassNews::Ended) => (Self::Passing { again: false }, true),
            (Self::Passing { again: false }, PassNews::Ended) => (Self::Resting, false),
            (Self::Passing { again: _ }, PassNews::Stop) => (Self::Stopping, false),
            (Self::Stopping, PassNews::Ended) => (Self::Stopped, false),
            (Self::Stopping, PassNews::Due | PassNews::Stop) => (Self::Stopping, false),
            (Self::Stopped, PassNews::Due | PassNews::Ended | PassNews::Stop) => (Self::Stopped, false),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ActorCore<PassNews, StartPass> for Passes {
    fn step(self, message: PassNews) -> (Self, Vec<StartPass>) {
        let (next, starts) = self.turn(message);
        let mut started = Vec::new();
        if starts {
            started.push(StartPass);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(started@.len() == (if starts { 1nat } else { 0nat }));
            assert(started@.to_multiset().len() == started@.len());
            assert forall|running: Multiset<StartPass>| #[trigger] self.holds(running) && Self::arrives(message)
                implies next.holds(running.add(started@.to_multiset())) by {}
            assert forall|running: Multiset<StartPass>, done: StartPass|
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
