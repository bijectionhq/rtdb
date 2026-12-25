//! How a disposal ends the erase jobs of its database before it deletes what they store, without its I/O.
//!
//! It begins once every erase of the database is retired, or once no relative is left. An attempt stores its intent and then
//! asks whether its erase is retired (`erasure/swap/send_run.rs`), so no new one sends any more. The disposal closes every swap
//! whose intent stands, so nothing of an erase can land in a file of a relative. Only then does it ask whether a relative
//! still reads what the erases stored. If none does, none ever will again, and it writes the mark that ends the erases.
//! After that it lists what is stored and closes the swaps once more, so that no swap can land after it passed.
//!
//! While a relative reads the files the disposal writes no mark. It closes the attempts that it finds all the same, and a later
//! one, for an erase that is not retired, swaps above that floor.
//!
//! The disposal waits for no job. An intent carries the time until which its swaps may be sent, and closing the keyrings
//! through that time takes no answer from the job that stored it.
//! `verification/verus/swap_or_mark` proves both sides together, over every order of their steps.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of the disposal.
pub enum Act {
    /// List the intents, and close the swaps of each, before anybody asks for readers.
    Settle,
    /// Ask whether a relative reads what an erase of the database stored.
    Look,
    /// Write the mark that ends the erases of the database.
    Mark,
    /// List what is stored for the database, and what is still claimed.
    List,
    /// List the intents, and close the swaps of each.
    Close,
}

/// What came of an act. `L` is what was listed, and `W` says what the disposal waits for.
pub enum Told<L, W, F> {
    /// Whether a relative reads it. An answer that did not come counts as yes.
    Read(bool),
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

/// `marks`: this run wrote the mark. Without it a relative still needs the erases.
pub enum Stage<L> {
    Settling,
    Looking,
    Marking,
    Listing { marks: bool },
    Closing { marks: bool, listed: L },
}

pub struct EndRun<L> {
    pub stage: Stage<L>,
}

/// The end `Ok` lets the disposal go on to delete what was listed, and says whether the mark stands. Without it the ledger and the
/// progress stay.
pub type Turn<L, W, F> = Next<Act, EndRun<L>, Result<(L, bool), Unfinished<W, F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

/// Every swap is closed whose intent stood when the run began.
pub uninterp spec fn settled() -> bool;
/// No relative read what the erases stored, asked after that.
pub uninterp spec fn unread() -> bool;
/// The mark stands.
pub uninterp spec fn marked() -> bool;
/// Every swap is closed whose intent stood when the last act began.
pub uninterp spec fn closed() -> bool;

pub open spec fn answered<L, W, F>(act: Act, told: Told<L, W, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Settle, Told::Closed(all)) => all ==> settled(),
        (Act::Look, Told::Read(read)) => !read ==> unread(),
        (Act::Mark, Told::Marked) => marked(),
        (Act::List, Told::Listed(_) | Told::Waits(_)) => true,
        (Act::Close, Told::Closed(all)) => all ==> closed(),
        _ => false,
    }
}

pub open spec fn next<L, W, F>(act: Act, stage: Stage<L>) -> Turn<L, W, F> { Next::Ask(act, EndRun { stage }) }

/// `needed`: a relative can still need an erase of the database.
pub open spec fn first<L, W, F>(needed: bool) -> Turn<L, W, F> {
    if needed { next(Act::List, Stage::Listing { marks: false }) } else { next(Act::Settle, Stage::Settling) }
}

/// The erases ended, and in this order.
pub open spec fn ended() -> bool { settled() && unread() && marked() }

impl<L> EndRun<L> {
    pub open spec fn follows<W, F>(self, told: Told<L, W, F>) -> Turn<L, W, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Settling, Told::Closed(all)) => if all { next(Act::Look, Stage::Looking) } else { Next::Done(Err(Unfinished::Unclosed)) },
            (Stage::Looking, Told::Read(read)) => if read { next(Act::List, Stage::Listing { marks: false }) } else { next(Act::Mark, Stage::Marking) },
            (Stage::Marking, Told::Marked) => next(Act::List, Stage::Listing { marks: true }),
            (Stage::Listing { marks }, Told::Listed(listed)) => next(Act::Close, Stage::Closing { marks, listed }),
            (Stage::Listing { .. }, Told::Waits(wait)) => Next::Done(Err(Unfinished::Waits(wait))),
            (Stage::Closing { marks, listed }, Told::Closed(all)) => if all { Next::Done(Ok((listed, marks))) } else { Next::Done(Err(Unfinished::Unclosed)) },
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Settling, Act::Settle) => true,
            (Stage::Looking, Act::Look) => settled(),
            (Stage::Marking, Act::Mark) => settled() && unread(),
            (Stage::Listing { marks }, Act::List) => marks ==> ended(),
            (Stage::Closing { marks, .. }, Act::Close) => marks ==> ended(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Settling => 5,
            Stage::Looking => 4,
            Stage::Marking => 3,
            Stage::Listing { .. } => 2,
            Stage::Closing { .. } => 1,
        })
    }
}

impl<L, W, F> Law<Act, Told<L, W, F>, Result<(L, bool), Unfinished<W, F>>> for EndRun<L> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<L, W, F>) -> bool { answered(request, answer) }

    /// Nothing is deleted before the swaps that were announced are closed. The mark is reported only where it stands, and it was
    /// written only after no relative read what the closed swaps left.
    open spec fn meets(goal: (), end: Result<(L, bool), Unfinished<W, F>>) -> bool {
        end matches Ok((_, marks)) ==> closed() && (marks ==> ended())
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the end of the erases. `needed`: a relative can still need one of them.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act, Told<L, W, F>, Result<(L, bool), Unfinished<W, F>>, EndRun<L>>(out, ()),
        out == first::<L, W, F>(needed),
))]
pub fn begin<L, W, F>(needed: bool) -> Turn<L, W, F> {
    if needed {
        Next::Ask(Act::List, EndRun { stage: Stage::Listing { marks: false } })
    } else {
        Next::Ask(Act::Settle, EndRun { stage: Stage::Settling })
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<L> EndRun<L> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<L, W, F>, Result<(L, bool), Unfinished<W, F>>, EndRun<L>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<W, F>(self, told: Told<L, W, F>) -> Turn<L, W, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Settling, Told::Closed(true)) => Next::Ask(Act::Look, EndRun { stage: Stage::Looking }),
            (Stage::Looking, Told::Read(true)) => Next::Ask(Act::List, EndRun { stage: Stage::Listing { marks: false } }),
            (Stage::Looking, Told::Read(false)) => Next::Ask(Act::Mark, EndRun { stage: Stage::Marking }),
            (Stage::Marking, Told::Marked) => Next::Ask(Act::List, EndRun { stage: Stage::Listing { marks: true } }),
            (Stage::Listing { marks }, Told::Listed(listed)) =>
                Next::Ask(Act::Close, EndRun { stage: Stage::Closing { marks, listed } }),
            (Stage::Listing { .. }, Told::Waits(wait)) => Next::Done(Err(Unfinished::Waits(wait))),
            (Stage::Closing { marks, listed }, Told::Closed(true)) => Next::Done(Ok((listed, marks))),
            (Stage::Settling | Stage::Closing { .. }, Told::Closed(false)) => Next::Done(Err(Unfinished::Unclosed)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<L, W, F> Plan<Act, Told<L, W, F>, Result<(L, bool), Unfinished<W, F>>> for EndRun<L> {
    fn step(self, answer: Told<L, W, F>) -> Turn<L, W, F> {
        self.on(answer)
    }
}
