//! How a disposal ends the erase jobs of its database before it deletes what they store, without its I/O.
//!
//! Once no relative can need an erase of the database, the disposal writes the mark that ends its erases. Only then does it
//! list what is stored and close every swap whose intent stands. An attempt stores its intent before it asks for the mark
//! (`erasure/swap/send_run.rs`), so no swap of it can land after the disposal passed. While a relative reads the files the
//! disposal writes no mark. It closes the attempts that it finds all the same, and a later one swaps above that floor.
//!
//! The disposal waits for no job. An intent carries the time until which its swaps may be sent, and closing the keyrings
//! through that time takes no answer from the job that stored it.
//! `verification/verus/swap_or_mark` proves both sides together, over every order of their steps.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of the disposal.
pub enum Act {
    /// Write the mark that ends the erases of the database.
    Mark,
    /// List what is stored for the database, and what is still claimed.
    List,
    /// List the intents, and close the swaps of each.
    Close,
}

/// What came of an act. `L` is what was listed, and `W` says what the disposal waits for.
pub enum Told<L, W, F> {
    Marked,
    Listed(L),
    /// Something that is stored is still claimed, so nothing is deleted yet.
    Waits(W),
    /// Whether every swap of a stored intent is closed.
    Closed(bool),
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<W, F> {
    Waits(W),
    /// Some swap can still land. The next pass closes it.
    Unclosed,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

/// `marks`: this run writes the mark. Without it a relative still needs the erases.
pub enum Stage<L> {
    Marking,
    Listing { marks: bool },
    Closing { marks: bool, listed: L },
}

pub struct EndRun<L> {
    pub stage: Stage<L>,
}

/// The end `Ok` lets the disposal go on to delete what was listed.
pub type Turn<L, W, F> = Next<Act, EndRun<L>, Result<L, Unfinished<W, F>>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

/// The mark stands.
pub uninterp spec fn marked() -> bool;
/// Every swap is closed whose intent stood when the last act began.
pub uninterp spec fn closed() -> bool;

pub open spec fn answered<L, W, F>(act: Act, told: Told<L, W, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Mark, Told::Marked) => marked(),
        (Act::List, Told::Listed(_) | Told::Waits(_)) => true,
        (Act::Close, Told::Closed(all)) => all ==> closed(),
        _ => false,
    }
}

pub open spec fn next<L, W, F>(act: Act, stage: Stage<L>) -> Turn<L, W, F> { Next::Ask(act, EndRun { stage }) }

/// `needed`: a relative can still need an erase of the database.
pub open spec fn first<L, W, F>(needed: bool) -> Turn<L, W, F> {
    if needed { next(Act::List, Stage::Listing { marks: false }) } else { next(Act::Mark, Stage::Marking) }
}

impl<L> EndRun<L> {
    pub open spec fn marks(self) -> bool {
        match self.stage {
            Stage::Marking => true,
            Stage::Listing { marks } => marks,
            Stage::Closing { marks, .. } => marks,
        }
    }

    pub open spec fn follows<W, F>(self, told: Told<L, W, F>) -> Turn<L, W, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Marking, Told::Marked) => next(Act::List, Stage::Listing { marks: true }),
            (Stage::Listing { marks }, Told::Listed(listed)) => next(Act::Close, Stage::Closing { marks, listed }),
            (Stage::Listing { .. }, Told::Waits(wait)) => Next::Done(Err(Unfinished::Waits(wait))),
            (Stage::Closing { listed, .. }, Told::Closed(all)) => if all { Next::Done(Ok(listed)) } else { Next::Done(Err(Unfinished::Unclosed)) },
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Marking, Act::Mark) => true,
            (Stage::Listing { marks }, Act::List) => marks ==> marked(),
            (Stage::Closing { marks, .. }, Act::Close) => marks ==> marked(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Marking => 3,
            Stage::Listing { .. } => 2,
            Stage::Closing { .. } => 1,
        })
    }
}

impl<L, W, F> Law<Act, Told<L, W, F>, Result<L, Unfinished<W, F>>> for EndRun<L> {
    /// Whether the run writes the mark.
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.marks() }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<L, W, F>) -> bool { answered(request, answer) }

    /// Nothing is deleted before the swaps that were announced are closed, and after them no other is announced and sent.
    open spec fn meets(marks: bool, end: Result<L, Unfinished<W, F>>) -> bool { end is Ok ==> closed() && (marks ==> marked()) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the end of the erases. `needed`: a relative can still need one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Act, Told<L, W, F>, Result<L, Unfinished<W, F>>, EndRun<L>>(out, !needed),
        out == first::<L, W, F>(needed),
))]
pub fn begin<L, W, F>(needed: bool) -> Turn<L, W, F> {
    if needed {
        Next::Ask(Act::List, EndRun { stage: Stage::Listing { marks: false } })
    } else {
        Next::Ask(Act::Mark, EndRun { stage: Stage::Marking })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<L> EndRun<L> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<L, W, F>, Result<L, Unfinished<W, F>>, EndRun<L>>(out, self.marks()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<W, F>(self, told: Told<L, W, F>) -> Turn<L, W, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Marking, Told::Marked) => Next::Ask(Act::List, EndRun { stage: Stage::Listing { marks: true } }),
            (Stage::Listing { marks }, Told::Listed(listed)) =>
                Next::Ask(Act::Close, EndRun { stage: Stage::Closing { marks, listed } }),
            (Stage::Listing { .. }, Told::Waits(wait)) => Next::Done(Err(Unfinished::Waits(wait))),
            (Stage::Closing { listed, .. }, Told::Closed(true)) => Next::Done(Ok(listed)),
            (Stage::Closing { .. }, Told::Closed(false)) => Next::Done(Err(Unfinished::Unclosed)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<L, W, F> Plan<Act, Told<L, W, F>, Result<L, Unfinished<W, F>>> for EndRun<L> {
    fn step(self, answer: Told<L, W, F>) -> Turn<L, W, F> {
        self.on(answer)
    }
}
