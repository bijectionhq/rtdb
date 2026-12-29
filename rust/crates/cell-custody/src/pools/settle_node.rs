//! A row is forgotten only after positive confirmation of retirement.
//!
//! The served log of an ended node is retired only when it is closed, when every claim in it is settled, or when an operator gave
//! it up. A missing log can still be born, so its birth is made impossible first. An answer that proves nothing leaves the row.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Act { Look, Spend, Settle, Retire, Forget }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Told { Unborn, Open, Closed, Settled, Waiting, Released, Forgotten, Blocked, Not }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stays { Blocked, Waiting, NotDone, Unsettled }

/// What the pool's log says of the journal of the ended node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Journal { Unborn, Standing, Closed, Lost }

pub struct SettleNode {
    pub act: Act,
    pub given_up: bool,
}

pub type Turn = Next<Act, SettleNode, Result<(), Stays>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the log. They have no definition, so whatever is proved holds for every history.

/// The log takes no more records: it was closed, or it can't be born any more.
pub uninterp spec fn closed() -> bool;
/// Every claim in the log has its end.
pub uninterp spec fn claims_settled() -> bool;
/// An operator gave the log up.
pub uninterp spec fn stated() -> bool;
/// The log is retired.
pub uninterp spec fn released() -> bool;
/// The row is deleted.
pub uninterp spec fn forgotten() -> bool;

/// All that has to hold before the log may be retired.
pub open spec fn may_retire() -> bool { closed() || claims_settled() || stated() }

pub open spec fn answered(act: Act, told: Told) -> bool {
    match (act, told) {
        (_, Told::Blocked | Told::Not) => true,
        (Act::Look, Told::Unborn) => true,
        (Act::Look | Act::Spend, Told::Open) => true,
        (Act::Look | Act::Spend, Told::Closed) => closed(),
        (Act::Settle, Told::Settled) => claims_settled(),
        (Act::Settle, Told::Waiting) => true,
        (Act::Retire, Told::Released) => released(),
        (Act::Forget, Told::Forgotten) => forgotten(),
        _ => false,
    }
}

pub open spec fn next(act: Act, given_up: bool) -> Turn { Next::Ask(act, SettleNode { act, given_up }) }

pub open spec fn stays(why: Stays) -> Turn { Next::Done(Err(why)) }

impl SettleNode {
    pub open spec fn asks(self, act: Act) -> bool {
        self.act == act && (self.given_up ==> stated()) && match act {
            Act::Retire => may_retire(),
            Act::Forget => may_retire() && released(),
            _ => true,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.act {
            Act::Look => 4,
            Act::Spend => 3,
            Act::Settle => 2,
            Act::Retire => 1,
            Act::Forget => 0,
        })
    }
}

impl Law<Act, Told, Result<(), Stays>> for SettleNode {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<(), Stays>) -> bool {
        end is Ok ==> may_retire() && released() && forgotten()
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// What a look tells the plan. A journal whose id is `spent` never takes a record. No loss is ever declared for a journal, so
/// `None` for one is an integrity fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match journal {
        Journal::Unborn => Some(Told::Unborn),
        Journal::Closed => Some(Told::Closed),
        Journal::Standing => Some(if spent { Told::Closed } else { Told::Open }),
        Journal::Lost => None,
    },
))]
pub fn looked(journal: Journal, spent: bool) -> Option<Told> {
    match journal {
        Journal::Unborn => Some(Told::Unborn),
        Journal::Closed => Some(Told::Closed),
        Journal::Standing => Some(if spent { Told::Closed } else { Told::Open }),
        Journal::Lost => None,
    }
}

/// What the settlement tells the plan while `open` databases still have a claim in the journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if open == 0 { Told::Settled } else { Told::Waiting },
))]
pub fn claims_told(open: usize) -> Told {
    if open == 0 { Told::Settled } else { Told::Waiting }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(act, given_up)))]
fn ask(act: Act, given_up: bool) -> Turn { Next::Ask(act, SettleNode { act, given_up }) }

/// The first request. `given_up`: an operator gave the log up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires given_up ==> stated(),
    ensures
        leads::<Act, Told, Result<(), Stays>, SettleNode>(out, ()),
        out == next(Act::Look, given_up),
))]
pub fn begin(given_up: bool) -> Turn { ask(Act::Look, given_up) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SettleNode {
    /// The next request after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told, Result<(), Stays>, SettleNode>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == match (self.act, told) {
                (Act::Look, Told::Unborn) => next(Act::Spend, self.given_up),
                (Act::Look | Act::Spend, Told::Open) => next(Act::Settle, self.given_up),
                (Act::Look | Act::Spend, Told::Closed) => next(Act::Retire, self.given_up),
                (Act::Settle, Told::Settled) => next(Act::Retire, self.given_up),
                (Act::Settle, Told::Waiting) =>
                    if self.given_up { next(Act::Retire, true) } else { stays(Stays::Waiting) },
                (Act::Retire, Told::Released) => next(Act::Forget, self.given_up),
                (Act::Forget, Told::Forgotten) => Next::Done(Ok(())),
                (_, Told::Blocked) => stays(Stays::Blocked),
                (_, Told::Not) => stays(Stays::NotDone),
                _ => stays(Stays::Unsettled),
            },
    ))]
    pub fn on(self, told: Told) -> Turn {
        let next = match (self.act, told) {
            (Act::Look, Told::Unborn) => Act::Spend,
            (Act::Look | Act::Spend, Told::Open) => Act::Settle,
            (Act::Look | Act::Spend, Told::Closed) | (Act::Settle, Told::Settled) => Act::Retire,
            (Act::Settle, Told::Waiting) if self.given_up => Act::Retire,
            (Act::Settle, Told::Waiting) => return Next::Done(Err(Stays::Waiting)),
            (Act::Retire, Told::Released) => Act::Forget,
            (Act::Forget, Told::Forgotten) => return Next::Done(Ok(())),
            (_, Told::Blocked) => return Next::Done(Err(Stays::Blocked)),
            (_, Told::Not) => return Next::Done(Err(Stays::NotDone)),
            _ => return Next::Done(Err(Stays::Unsettled)),
        };
        ask(next, self.given_up)
    }
}

#[cfg(not(verus_keep_ghost))]
impl Law<Act, Told, Result<(), Stays>> for SettleNode {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Plan<Act, Told, Result<(), Stays>> for SettleNode {
    fn step(self, answer: Told) -> Turn {
        self.on(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn giving_up_a_claim_never_implies_successful_retirement() {
        for given_up in [false, true] {
            let Next::Ask(Act::Look, look) = begin(given_up) else { panic!() };
            let Next::Ask(Act::Settle, settle) = look.step(Told::Open) else { panic!() };
            let Next::Ask(Act::Retire, retire) = settle.step(Told::Settled) else { panic!() };
            assert!(matches!(retire.step(Told::Not), Next::Done(Err(Stays::NotDone))));
        }
    }
}
