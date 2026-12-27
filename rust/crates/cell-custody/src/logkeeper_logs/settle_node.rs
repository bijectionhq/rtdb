//! What another node of the pool does with the served log of a node that ended, without the I/O.
//!
//! Its claims get their ends, what a loss revoked is told, and only then the log ends. A log that was never born is made
//! impossible, because a birth that is still on its way would leave segments that nobody finds. Once the log has ended, its
//! keys and its keepers' copies go. The node's row goes last.
//! What can't be found out leaves the row, and a later pass begins again. Only an operator's statement passes over a log
//! that can't be settled or ended. `verification/verus/ended_node` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One request about the served log of an ended node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Act {
    /// Read where the log stands.
    Look,
    /// Make the birth of the log impossible.
    Spend,
    /// Decide the open claims of the log, and tell every incident in it.
    Settle,
    /// End the log, over a replay that this process told, and without an open claim unless `given_up`.
    End { given_up: bool },
    /// Destroy the ended log, its keys first and then the copies of every keeper.
    Release,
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
    Looking,
    Spending,
    Settling,
    Ending,
    Releasing,
    Forgetting,
}

/// A process that waits for the answer to one request.
pub struct SettleNode {
    pub stage: Stage,
    /// An operator gave up what the log still held.
    pub given_up: bool,
}

pub type Turn = Next<Act, SettleNode, Result<(), Stays>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the node. They have no definition, so whatever is proved holds for every history.

/// The node of the log has ended.
pub uninterp spec fn gone() -> bool;
/// An operator recorded what may be missing.
pub uninterp spec fn stated() -> bool;
/// Every claim has its end in the served log, and this process told each one that a loss revoked.
pub uninterp spec fn settled_and_told() -> bool;
/// The log has ended, or its birth is impossible.
pub uninterp spec fn over() -> bool;
/// Nothing of the log is left on a keeper, and no key of it.
pub uninterp spec fn let_go() -> bool;

/// Nothing is left to do for the log, or it is given up.
pub open spec fn finished() -> bool { (over() && let_go()) || stated() }

pub open spec fn answered(act: Act, told: Told) -> bool {
    match (act, told) {
        (_, Told::Not | Told::Blocked) => true,
        (Act::Look, Told::Unborn | Told::Open) => true,
        (Act::Look, Told::Ended) => over(),
        // A log without a birth has no segment.
        (Act::Look | Act::Spend, Told::Spent) => over() && let_go(),
        // The birth came first.
        (Act::Spend, Told::Open) => true,
        (Act::Settle, Told::Settled) => settled_and_told(),
        (Act::Settle, Told::Waiting | Told::Undecided) => true,
        (Act::End { .. }, Told::Ended) => over(),
        (Act::Release, Told::Released) => let_go(),
        (Act::Forget, Told::Forgotten) => true,
        _ => false,
    }
}

/// What has to hold before a request is made.
pub open spec fn may(act: Act) -> bool {
    gone() && match act {
        Act::End { given_up } => if given_up { stated() } else { settled_and_told() },
        Act::Release => over(),
        Act::Forget => finished(),
        _ => true,
    }
}

pub open spec fn next(act: Act, stage: Stage, given_up: bool) -> Turn { Next::Ask(act, SettleNode { stage, given_up }) }

pub open spec fn stays(why: Stays) -> Turn { Next::Done(Err(why)) }

/// The last request.
pub open spec fn onward(given_up: bool) -> Turn { next(Act::Forget, Stage::Forgetting, given_up) }

/// The first request about a log that is open.
pub open spec fn close(given_up: bool) -> Turn { next(Act::Settle, Stage::Settling, given_up) }

/// An open log that can't be settled or ended stays, unless it is given up.
pub open spec fn passed_over(given_up: bool, why: Stays) -> Turn {
    if given_up { onward(given_up) } else { stays(why) }
}

impl SettleNode {
    pub open spec fn asks(self, act: Act) -> bool {
        may(act) && (self.given_up ==> stated()) && match (self.stage, act) {
            (Stage::Looking, Act::Look) => true,
            (Stage::Spending, Act::Spend) => true,
            (Stage::Settling, Act::Settle) => true,
            (Stage::Ending, Act::End { given_up }) => given_up == self.given_up,
            (Stage::Releasing, Act::Release) => true,
            (Stage::Forgetting, Act::Forget) => true,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking => 5,
            Stage::Spending => 4,
            Stage::Settling => 3,
            Stage::Ending => 2,
            Stage::Releasing => 1,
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
        end is Ok ==> finished()
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// The first request. The caller knows that the node has ended, and passes `given_up` only with an operator's record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires gone(), given_up ==> stated(),
    ensures
        leads::<Act, Told, Result<(), Stays>, SettleNode>(out, ()),
        out == next(Act::Look, Stage::Looking, given_up),
))]
pub fn begin(given_up: bool) -> Turn {
    ask(Act::Look, Stage::Looking, given_up)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(act, stage, given_up)))]
fn ask(act: Act, stage: Stage, given_up: bool) -> Turn { Next::Ask(act, SettleNode { stage, given_up }) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == onward(given_up)))]
fn go_on(given_up: bool) -> Turn { ask(Act::Forget, Stage::Forgetting, given_up) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == close(given_up)))]
fn begin_close(given_up: bool) -> Turn { ask(Act::Settle, Stage::Settling, given_up) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == passed_over(given_up, why)))]
fn pass_over(given_up: bool, why: Stays) -> Turn {
    if given_up { go_on(given_up) } else { Next::Done(Err(why)) }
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
                (Stage::Looking, Told::Unborn) => next(Act::Spend, Stage::Spending, self.given_up),
                (Stage::Looking | Stage::Spending, Told::Open) => close(self.given_up),
                (Stage::Looking | Stage::Ending, Told::Ended) =>
                    next(Act::Release, Stage::Releasing, self.given_up),
                (Stage::Looking | Stage::Spending, Told::Spent) => onward(self.given_up),
                (Stage::Settling, Told::Settled) => next(
                    Act::End { given_up: self.given_up }, Stage::Ending, self.given_up,
                ),
                (Stage::Settling, Told::Waiting) => if self.given_up {
                    next(Act::End { given_up: true }, Stage::Ending, true)
                } else { stays(Stays::Waiting) },
                (Stage::Settling, Told::Undecided) => if self.given_up {
                    next(Act::End { given_up: true }, Stage::Ending, true)
                } else { stays(Stays::Undecided) },
                (Stage::Settling, Told::Not) => passed_over(self.given_up, Stays::NotDone),
                (Stage::Ending, Told::Not) => passed_over(self.given_up, Stays::NotDone),
                (Stage::Releasing, Told::Released) => onward(self.given_up),
                (Stage::Forgetting, Told::Forgotten) => Next::Done(Ok(())),
                (_, Told::Blocked) => stays(Stays::Blocked),
                (_, Told::Not) => stays(Stays::NotDone),
                _ => stays(Stays::Unsettled),
            },
    ))]
    pub fn on(self, told: Told) -> Turn {
        let given_up = self.given_up;
        match (self.stage, told) {
            (Stage::Looking, Told::Unborn) => ask(Act::Spend, Stage::Spending, given_up),
            (Stage::Looking | Stage::Spending, Told::Open) => begin_close(given_up),
            (Stage::Looking | Stage::Ending, Told::Ended) =>
                ask(Act::Release, Stage::Releasing, given_up),
            (Stage::Looking | Stage::Spending, Told::Spent) => go_on(given_up),
            (Stage::Settling, Told::Settled) => end_log(given_up),
            (Stage::Settling, Told::Waiting) =>
                if given_up { end_log(true) } else { Next::Done(Err(Stays::Waiting)) },
            (Stage::Settling, Told::Undecided) =>
                if given_up { end_log(true) } else { Next::Done(Err(Stays::Undecided)) },
            (Stage::Settling, Told::Not) => pass_over(given_up, Stays::NotDone),
            (Stage::Ending, Told::Not) => pass_over(given_up, Stays::NotDone),
            (Stage::Releasing, Told::Released) => go_on(given_up),
            (Stage::Forgetting, Told::Forgotten) => Next::Done(Ok(())),
            (_, Told::Blocked) => Next::Done(Err(Stays::Blocked)),
            (_, Told::Not) => Next::Done(Err(Stays::NotDone)),
            _ => Next::Done(Err(Stays::Unsettled)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == next(Act::End { given_up }, Stage::Ending, given_up),
))]
fn end_log(given_up: bool) -> Turn {
    ask(Act::End { given_up }, Stage::Ending, given_up)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Plan<Act, Told, Result<(), Stays>> for SettleNode {
    fn step(self, answer: Told) -> Turn {
        self.on(answer)
    }
}
