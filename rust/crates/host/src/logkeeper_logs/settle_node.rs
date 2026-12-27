//! What another node of the pool does with the two logs of a node that ended, without the I/O.
//!
//! The served log goes first: its claims get their ends, what a loss revoked is told, and only then the log ends. The probe
//! log holds nothing and just ends. A log that was never born is made impossible, because a birth that is still on its way
//! would leave segments that nobody finds. Once a log has ended, its keepers and keys are let go. The node's row goes last.
//! What can't be found out leaves the row, and a later pass begins again. Only an operator's statement passes over a log
//! that can't be settled or ended. `verification/verus/ended_node` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One of the node's two logs.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Which { Served, Probe }

/// One request about the logs of an ended node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Act {
    /// Read where the log stands.
    Look { log: Which },
    /// Make the birth of the log impossible.
    Spend { log: Which },
    /// Decide the open claims of the served log, and tell every incident in it.
    Settle,
    /// End the log. The served log only over a replay that this process told, and without an open claim unless `given_up`.
    End { log: Which, given_up: bool },
    /// Retire the ended log's keys and await the ledger's settlement of every keeper.
    Release { log: Which },
    /// Delete the node's row.
    Forget,
}

/// What came of a request.
#[derive(Clone, Copy)]
pub enum Told {
    Unborn,
    Open,
    Ended,
    Spent,
    Settled,
    /// Every open claim is on a segment that is still written.
    Waiting,
    /// An open claim can't be decided now.
    Undecided,
    Released,
    Forgotten,
    /// A permanent refusal needs intervention, even if an operator gave up the claims.
    Blocked,
    /// It was not done, or nobody knows.
    Not,
}

/// Why the row stays.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stays {
    Blocked,
    Waiting,
    Undecided,
    /// A request was not done, or nobody knows.
    NotDone,
    /// The answer belongs to another request.
    Unsettled,
}

#[derive(Clone, Copy)]
pub enum Stage {
    Looking { log: Which },
    Spending { log: Which },
    Settling,
    Ending { log: Which },
    Releasing { log: Which },
    Forgetting,
}

/// A process that waits for the answer to one request.
pub struct SettleNode {
    pub stage: Stage,
    /// An operator gave up what these logs still held.
    pub given_up: bool,
}

pub type Turn = Next<Act, SettleNode, Result<(), Stays>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the node. They have no definition, so whatever is proved holds for every history.

/// The node of these logs has ended.
pub uninterp spec fn gone() -> bool;
/// An operator recorded what may be missing.
pub uninterp spec fn stated() -> bool;
/// Every claim has its end in the served log, and this process told each one that a loss revoked.
pub uninterp spec fn settled_and_told() -> bool;
/// The log has ended, or its birth is impossible.
pub uninterp spec fn over(log: Which) -> bool;
/// Nothing of the log is left that no ledger row names.
pub uninterp spec fn let_go(log: Which) -> bool;

/// Nothing is left to do for the log, or it is given up.
pub open spec fn finished(log: Which) -> bool { (over(log) && let_go(log)) || stated() }

pub open spec fn answered(act: Act, told: Told) -> bool {
    match (act, told) {
        (_, Told::Not | Told::Blocked) => true,
        (Act::Look { .. }, Told::Unborn | Told::Open) => true,
        (Act::Look { log }, Told::Ended) => over(log),
        // A log without a birth has no segment.
        (Act::Look { log } | Act::Spend { log }, Told::Spent) => over(log) && let_go(log),
        // The birth came first.
        (Act::Spend { .. }, Told::Open) => true,
        (Act::Settle, Told::Settled) => settled_and_told(),
        (Act::Settle, Told::Waiting | Told::Undecided) => true,
        (Act::End { log, .. }, Told::Ended) => over(log),
        (Act::Release { log }, Told::Released) => let_go(log),
        (Act::Forget, Told::Forgotten) => true,
        _ => false,
    }
}

/// What has to hold before a request is made.
pub open spec fn may(act: Act) -> bool {
    gone() && match act {
        Act::End { log: Which::Served, given_up } => if given_up { stated() } else { settled_and_told() },
        Act::Release { log } => over(log),
        Act::Forget => finished(Which::Served) && finished(Which::Probe),
        _ => true,
    }
}

pub open spec fn next(act: Act, stage: Stage, given_up: bool) -> Turn { Next::Ask(act, SettleNode { stage, given_up }) }

pub open spec fn stays(why: Stays) -> Turn { Next::Done(Err(why)) }

/// The request after the last one about `log`.
pub open spec fn onward(log: Which, given_up: bool) -> Turn {
    match log {
        Which::Served => next(Act::Look { log: Which::Probe }, Stage::Looking { log: Which::Probe }, given_up),
        Which::Probe => next(Act::Forget, Stage::Forgetting, given_up),
    }
}

/// The first request about a log that is open.
pub open spec fn close(log: Which, given_up: bool) -> Turn {
    match log {
        Which::Served => next(Act::Settle, Stage::Settling, given_up),
        Which::Probe => next(Act::End { log, given_up }, Stage::Ending { log }, given_up),
    }
}

/// An open log that can't be settled or ended stays, unless it is given up.
pub open spec fn passed_over(log: Which, given_up: bool, why: Stays) -> Turn {
    if given_up { onward(log, given_up) } else { stays(why) }
}

pub open spec fn order(log: Which) -> nat {
    match log { Which::Served => 6, Which::Probe => 1 }
}

impl SettleNode {
    /// The log that the stage is about has the logs before it behind it.
    pub open spec fn in_order(self) -> bool {
        match self.stage {
            Stage::Looking { log: Which::Probe } | Stage::Spending { log: Which::Probe }
            | Stage::Ending { log: Which::Probe } | Stage::Releasing { log: Which::Probe } => finished(Which::Served),
            _ => true,
        }
    }

    pub open spec fn asks(self, act: Act) -> bool {
        may(act) && (self.given_up ==> stated()) && self.in_order() && match (self.stage, act) {
            (Stage::Looking { log }, Act::Look { log: named }) => log == named,
            (Stage::Spending { log }, Act::Spend { log: named }) => log == named,
            (Stage::Settling, Act::Settle) => true,
            (Stage::Ending { log }, Act::End { log: named, given_up }) => log == named && given_up == self.given_up,
            (Stage::Releasing { log }, Act::Release { log: named }) => log == named,
            (Stage::Forgetting, Act::Forget) => true,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking { log } => order(log) + 4,
            Stage::Spending { log } => order(log) + 3,
            Stage::Settling => order(Which::Served) + 2,
            Stage::Ending { log } => order(log) + 1,
            Stage::Releasing { log } => order(log),
            Stage::Forgetting => 0,
        })
    }
}

impl Law<Act, Told, Result<(), Stays>> for SettleNode {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<(), Stays>) -> bool {
        end is Ok ==> finished(Which::Served) && finished(Which::Probe)
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// The first request. The caller knows that the node has ended, and passes `given_up` only with an operator's record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires gone(), given_up ==> stated(),
    ensures
        leads::<Act, Told, Result<(), Stays>, SettleNode>(out, ()),
        out == next(Act::Look { log: Which::Served }, Stage::Looking { log: Which::Served }, given_up),
))]
pub fn begin(given_up: bool) -> Turn {
    ask(Act::Look { log: Which::Served }, Stage::Looking { log: Which::Served }, given_up)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(act, stage, given_up)))]
fn ask(act: Act, stage: Stage, given_up: bool) -> Turn { Next::Ask(act, SettleNode { stage, given_up }) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == onward(log, given_up)))]
fn go_on(log: Which, given_up: bool) -> Turn {
    match log {
        Which::Served => ask(Act::Look { log: Which::Probe }, Stage::Looking { log: Which::Probe }, given_up),
        Which::Probe => ask(Act::Forget, Stage::Forgetting, given_up),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == close(log, given_up)))]
fn begin_close(log: Which, given_up: bool) -> Turn {
    match log {
        Which::Served => ask(Act::Settle, Stage::Settling, given_up),
        Which::Probe => ask(Act::End { log, given_up }, Stage::Ending { log }, given_up),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == passed_over(log, given_up, why)))]
fn pass_over(log: Which, given_up: bool, why: Stays) -> Turn {
    if given_up { go_on(log, given_up) } else { Next::Done(Err(why)) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SettleNode {
    /// The next request after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told, Result<(), Stays>, SettleNode>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == match (self.stage, told) {
                (Stage::Looking { log }, Told::Unborn) => next(Act::Spend { log }, Stage::Spending { log }, self.given_up),
                (Stage::Looking { log } | Stage::Spending { log }, Told::Open) => close(log, self.given_up),
                (Stage::Looking { log } | Stage::Ending { log }, Told::Ended) =>
                    next(Act::Release { log }, Stage::Releasing { log }, self.given_up),
                (Stage::Looking { log } | Stage::Spending { log }, Told::Spent) => onward(log, self.given_up),
                (Stage::Settling, Told::Settled) => next(
                    Act::End { log: Which::Served, given_up: self.given_up }, Stage::Ending { log: Which::Served }, self.given_up,
                ),
                (Stage::Settling, Told::Waiting) => if self.given_up {
                    next(Act::End { log: Which::Served, given_up: true }, Stage::Ending { log: Which::Served }, true)
                } else { stays(Stays::Waiting) },
                (Stage::Settling, Told::Undecided) => if self.given_up {
                    next(Act::End { log: Which::Served, given_up: true }, Stage::Ending { log: Which::Served }, true)
                } else { stays(Stays::Undecided) },
                (Stage::Settling, Told::Not) => passed_over(Which::Served, self.given_up, Stays::NotDone),
                (Stage::Ending { log }, Told::Not) => passed_over(log, self.given_up, Stays::NotDone),
                (Stage::Releasing { log }, Told::Released) => onward(log, self.given_up),
                (Stage::Forgetting, Told::Forgotten) => Next::Done(Ok(())),
                (_, Told::Blocked) => stays(Stays::Blocked),
                (_, Told::Not) => stays(Stays::NotDone),
                _ => stays(Stays::Unsettled),
            },
    ))]
    pub fn on(self, told: Told) -> Turn {
        let given_up = self.given_up;
        match (self.stage, told) {
            (Stage::Looking { log }, Told::Unborn) => ask(Act::Spend { log }, Stage::Spending { log }, given_up),
            (Stage::Looking { log } | Stage::Spending { log }, Told::Open) => begin_close(log, given_up),
            (Stage::Looking { log } | Stage::Ending { log }, Told::Ended) =>
                ask(Act::Release { log }, Stage::Releasing { log }, given_up),
            (Stage::Looking { log } | Stage::Spending { log }, Told::Spent) => go_on(log, given_up),
            (Stage::Settling, Told::Settled) => end_served(given_up),
            (Stage::Settling, Told::Waiting) =>
                if given_up { end_served(true) } else { Next::Done(Err(Stays::Waiting)) },
            (Stage::Settling, Told::Undecided) =>
                if given_up { end_served(true) } else { Next::Done(Err(Stays::Undecided)) },
            (Stage::Settling, Told::Not) => pass_over(Which::Served, given_up, Stays::NotDone),
            (Stage::Ending { log }, Told::Not) => pass_over(log, given_up, Stays::NotDone),
            (Stage::Releasing { log }, Told::Released) => go_on(log, given_up),
            (Stage::Forgetting, Told::Forgotten) => Next::Done(Ok(())),
            (_, Told::Blocked) => Next::Done(Err(Stays::Blocked)),
            (_, Told::Not) => Next::Done(Err(Stays::NotDone)),
            _ => Next::Done(Err(Stays::Unsettled)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == next(Act::End { log: Which::Served, given_up }, Stage::Ending { log: Which::Served }, given_up),
))]
fn end_served(given_up: bool) -> Turn {
    ask(Act::End { log: Which::Served, given_up }, Stage::Ending { log: Which::Served }, given_up)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Plan<Act, Told, Result<(), Stays>> for SettleNode {
    fn step(self, answer: Told) -> Turn {
        self.on(answer)
    }
}
