//! When a node ends itself because its served log is lost, without the I/O.
//!
//! A served log that lost its keepers for good comes back only with another process. A node that ends itself for any other
//! reason only takes its databases from a pool that may be in trouble already. So it leaves only when the break has lasted, a
//! node of its pool had the same keepers take a new segment after the break began, no other node left shortly before, and
//! the log is still broken then. What it can't find out keeps it where it is. `verification/verus/served_exit` mounts this
//! file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// How long a break lasts before the node looks for the way out. An operator is told at the same time.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const GIVE_UP_AFTER_MILLIS: u64 = 60_000;

/// How many nodes are asked in one try.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
pub const ASKED: u8 = 3;

/// One request of a node whose served log is broken.
#[derive(Clone, Copy)]
pub enum Act {
    /// Ask the `nth` other node of the pool whether the keepers take a segment.
    Ask { nth: u8 },
    /// Look whether the same break still stands. `won`: the exit is won already.
    Look { won: bool },
    /// Win the one exit that the pool has in a while.
    Win,
    /// Hand every database over and end the process.
    Leave,
}

/// What came of a request.
#[derive(Clone, Copy)]
pub enum Told {
    /// The keepers took a segment. Its roll began `age` before the answer, and the break had lasted for `failing` when the
    /// question was sent, both in milliseconds.
    Took { age: u64, failing: u64 },
    /// This node did not say that they do.
    NoWord,
    /// The pool has no such node.
    Nobody,
    Stands,
    Back,
    Won,
    /// Another node left before, or nobody knows who won.
    NotWon,
    Left,
}

/// Why the node stays.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stays {
    /// The break has not lasted yet.
    TooSoon,
    /// No node of the pool showed that the keepers take a segment, so the fault may be theirs.
    NoWord,
    /// The log works again, or another break stands.
    Back,
    NotWon,
    /// The answer belongs to another request.
    Unsettled,
}

#[derive(Clone, Copy)]
pub enum Stage {
    Asking { nth: u8 },
    Looking { won: bool },
    Winning,
    Leaving,
}

/// A node that waits for the answer to one request.
pub struct GiveUp {
    pub stage: Stage,
}

pub type Turn = Next<Act, GiveUp, Result<(), Stays>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the pool. They have no definition, so whatever is proved holds for every history.

/// The break has lasted for the bound.
pub uninterp spec fn lasted() -> bool;
/// The pool's keepers took a new segment after the break began.
pub uninterp spec fn keepers_took_one_since() -> bool;
/// The break still stood after such an answer, or, with `won`, after the exit was won.
pub uninterp spec fn still_broken(won: bool) -> bool;
/// This node won the pool's exit.
pub uninterp spec fn exit_won() -> bool;

pub open spec fn answered(act: Act, told: Told) -> bool {
    match (act, told) {
        // A roll that began before the break says nothing about it.
        (Act::Ask { .. }, Told::Took { age, failing }) => age <= failing ==> keepers_took_one_since(),
        (Act::Ask { .. }, Told::NoWord | Told::Nobody) => true,
        (Act::Look { won }, Told::Stands) => still_broken(won),
        (Act::Look { .. }, Told::Back) => true,
        (Act::Win, Told::Won) => exit_won(),
        (Act::Win, Told::NotWon) => true,
        (Act::Leave, Told::Left) => true,
        _ => false,
    }
}

pub open spec fn next(act: Act, stage: Stage) -> Turn { Next::Ask(act, GiveUp { stage }) }

pub open spec fn done(end: Result<(), Stays>) -> Turn { Next::Done(end) }

/// All that has to hold before a node may leave.
pub open spec fn may_leave() -> bool {
    lasted() && keepers_took_one_since() && exit_won() && still_broken(true)
}

/// The next node is asked, and after the last one the try ends.
pub open spec fn asks_on(nth: u8) -> Turn {
    if nth < ASKED - 1 {
        next(Act::Ask { nth: (nth + 1) as u8 }, Stage::Asking { nth: (nth + 1) as u8 })
    } else {
        done(Err(Stays::NoWord))
    }
}

impl GiveUp {
    pub open spec fn asks(self, act: Act) -> bool {
        lasted() && match (self.stage, act) {
            (Stage::Asking { nth }, Act::Ask { nth: asked }) => nth == asked,
            (Stage::Looking { won }, Act::Look { won: named }) =>
                won == named && keepers_took_one_since() && (won ==> exit_won()),
            (Stage::Winning, Act::Win) => keepers_took_one_since() && still_broken(false),
            (Stage::Leaving, Act::Leave) => may_leave(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Asking { nth } => if nth < ASKED { (4 + ASKED - nth) as nat } else { 4 },
            Stage::Looking { won: false } => 3,
            Stage::Winning => 2,
            Stage::Looking { won: true } => 1,
            Stage::Leaving => 0,
        })
    }
}

impl Law<Act, Told, Result<(), Stays>> for GiveUp {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<(), Stays>) -> bool { end is Ok ==> may_leave() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// The first request of a node whose break has lasted for `failing` milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires failing >= GIVE_UP_AFTER_MILLIS ==> lasted(),
    ensures
        leads::<Act, Told, Result<(), Stays>, GiveUp>(out, ()),
        out == (if failing >= GIVE_UP_AFTER_MILLIS {
            next(Act::Ask { nth: 0 }, Stage::Asking { nth: 0 })
        } else {
            done(Err(Stays::TooSoon))
        }),
))]
pub fn begin(failing: u64) -> Turn {
    if failing >= GIVE_UP_AFTER_MILLIS {
        Next::Ask(Act::Ask { nth: 0 }, GiveUp { stage: Stage::Asking { nth: 0 } })
    } else {
        Next::Done(Err(Stays::TooSoon))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl GiveUp {
    /// The next request after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told, Result<(), Stays>, GiveUp>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == match (self.stage, told) {
                (Stage::Asking { nth }, Told::Took { age, failing }) =>
                    if age <= failing { next(Act::Look { won: false }, Stage::Looking { won: false }) } else { asks_on(nth) },
                (Stage::Asking { nth }, Told::NoWord) => asks_on(nth),
                (Stage::Asking { .. }, Told::Nobody) => done(Err(Stays::NoWord)),
                (Stage::Looking { .. }, Told::Back) => done(Err(Stays::Back)),
                (Stage::Looking { won: false }, Told::Stands) => next(Act::Win, Stage::Winning),
                (Stage::Winning, Told::Won) => next(Act::Look { won: true }, Stage::Looking { won: true }),
                (Stage::Winning, Told::NotWon) => done(Err(Stays::NotWon)),
                (Stage::Looking { won: true }, Told::Stands) => next(Act::Leave, Stage::Leaving),
                (Stage::Leaving, Told::Left) => done(Ok(())),
                _ => done(Err(Stays::Unsettled)),
            },
    ))]
    pub fn on(self, told: Told) -> Turn {
        match (self.stage, told) {
            (Stage::Asking { .. }, Told::Took { age, failing }) if age <= failing =>
                Next::Ask(Act::Look { won: false }, GiveUp { stage: Stage::Looking { won: false } }),
            (Stage::Asking { nth }, Told::NoWord | Told::Took { .. }) => {
                if nth < ASKED - 1 {
                    Next::Ask(Act::Ask { nth: nth + 1 }, GiveUp { stage: Stage::Asking { nth: nth + 1 } })
                } else {
                    Next::Done(Err(Stays::NoWord))
                }
            }
            (Stage::Asking { .. }, Told::Nobody) => Next::Done(Err(Stays::NoWord)),
            (Stage::Looking { .. }, Told::Back) => Next::Done(Err(Stays::Back)),
            (Stage::Looking { won: false }, Told::Stands) => Next::Ask(Act::Win, GiveUp { stage: Stage::Winning }),
            (Stage::Winning, Told::Won) =>
                Next::Ask(Act::Look { won: true }, GiveUp { stage: Stage::Looking { won: true } }),
            (Stage::Winning, Told::NotWon) => Next::Done(Err(Stays::NotWon)),
            (Stage::Looking { won: true }, Told::Stands) => Next::Ask(Act::Leave, GiveUp { stage: Stage::Leaving }),
            (Stage::Leaving, Told::Left) => Next::Done(Ok(())),
            _ => Next::Done(Err(Stays::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl Law<Act, Told, Result<(), Stays>> for GiveUp {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Plan<Act, Told, Result<(), Stays>> for GiveUp {
    fn step(self, answer: Told) -> Turn {
        self.on(answer)
    }
}
