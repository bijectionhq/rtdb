//! What stands before a restore makes the record that goes back, without the calls. An awake writer and a parked database
//! take the same way, and only the head differs: the writer flushes its own, and the mark hides the parked one.
//!
//! The flush can raise the floor and take time, so the cut is judged again behind it. The place of the record and the erases
//! are read last, on the head that the record goes over. An erase that is accepted later is not the restore's to apply: it
//! stands in the ledger of its database, which every read of the restored head asks.
//! `verification/verus/rewind_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_run_plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_run_plan::contract::leads, vstd::prelude::*};

use super::order_step::RestoreOrder;

pub enum Ask {
    /// Judge the ordered cut against the head as it is, its floor and the erases that are retired, and order it.
    Judge,
    /// Flush the head into a published root.
    Flush,
    /// Judge again that the floor and the history keep the cut at this version.
    Keep { position: u64 },
    /// Read the last log position that was given out, and the one that the record takes.
    Place,
    /// Read the erase ledgers of the database and its ancestors afresh.
    Erases,
    /// Judge on that reading that no retired erase took effect above this version.
    Name { position: u64 },
}

pub enum Told<E> {
    Done,
    /// The answer to [`Ask::Judge`].
    Ordered(RestoreOrder),
    /// The answer to [`Ask::Place`].
    Stands { last: u64, at: u64 },
    /// The act failed, was refused, or nobody answered.
    Failed(E),
}

/// Where a restore goes back.
pub enum Point {
    /// The database already reads as the order asks.
    Unchanged,
    /// The record at log position `at` takes the database back to the version `position`.
    Back { position: u64, at: u64 },
}

/// No record was made.
pub enum Refusal<E> {
    Failed(E),
    /// The order asks for no record that goes back.
    Unfit,
    /// The place of the record was given out before.
    Used,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Judge,
    Flush { position: u64 },
    Keep { position: u64 },
    Place { position: u64 },
    Erases { position: u64, at: u64 },
    Name { position: u64, at: u64 },
}

/// The way of one restore to its record, waiting for one answer.
pub struct RewindRun {
    /// The head is parked and hidden by the restore's mark, so nobody writes to it.
    hidden: bool,
    stage: Stage,
}

type End<E> = Result<Point, Refusal<E>>;
type Step<E> = Next<Ask, RewindRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the head and the ledgers. They have no definition, so whatever is proved holds for every history.

/// The ordered cut was kept, its evidence opened and no erase at or above it was retired, on the head before any act.
pub uninterp spec fn judged() -> bool;
/// The head was flushed into a published root.
pub uninterp spec fn flushed() -> bool;
/// The head that the record goes over keeps the version `position`.
pub uninterp spec fn kept(position: u64) -> bool;
/// Every log position that was ever given out is at most `last`.
pub uninterp spec fn all_given(last: u64) -> bool;
/// The ledgers were read when that head already stood.
pub uninterp spec fn erases_read() -> bool;
/// That reading names every erase that took effect above `position`.
pub uninterp spec fn named(position: u64) -> bool;

/// Nothing is written to the head any more until the record is.
pub open spec fn stands(hidden: bool) -> bool { hidden || flushed() }

/// The record at `at` stands above every position that was given out.
pub open spec fn above(at: u64) -> bool { exists|last: u64| #[trigger] all_given(last) && last < at }

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Judge, Told::Ordered(_)) => judged(),
        (Ask::Flush, Told::Done) => flushed(),
        (Ask::Keep { position }, Told::Done) => kept(position),
        (Ask::Place, Told::Stands { last, .. }) => all_given(last),
        (Ask::Erases, Told::Done) => erases_read(),
        (Ask::Name { position }, Told::Done) => named(position),
        _ => false,
    }
}

impl RewindRun {
    pub closed spec fn is_hidden(self) -> bool { self.hidden }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Judge, Ask::Judge) => true,
            (Stage::Flush { .. }, Ask::Flush) => judged() && !self.hidden,
            (Stage::Keep { position }, Ask::Keep { position: asked }) => asked == position && judged() && stands(self.hidden),
            (Stage::Place { position }, Ask::Place) => judged() && stands(self.hidden) && kept(position),
            (Stage::Erases { position, at }, Ask::Erases) =>
                judged() && stands(self.hidden) && kept(position) && above(at),
            (Stage::Name { position, at }, Ask::Name { position: asked }) =>
                asked == position && judged() && stands(self.hidden) && kept(position) && above(at) && erases_read(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Judge => 5,
            Stage::Flush { .. } => 4,
            Stage::Keep { .. } => 3,
            Stage::Place { .. } => 2,
            Stage::Erases { .. } => 1,
            Stage::Name { .. } => 0,
        }
    }
}

/// What must hold before a record goes back.
pub open spec fn true_of<E>(hidden: bool, end: End<E>) -> bool {
    match end {
        Ok(Point::Unchanged) => judged(),
        Ok(Point::Back { position, at }) =>
            judged() && stands(hidden) && kept(position) && above(at) && erases_read() && named(position),
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for RewindRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.is_hidden() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(hidden: bool, end: End<E>) -> bool { true_of(hidden, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// The way of a restore over a parked head that its mark hides (`hidden`), or over the head of an awake writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, RewindRun>(out, hidden),
))]
pub fn begin<E>(hidden: bool) -> Step<E> { Next::Ask(Ask::Judge, RewindRun { hidden, stage: Stage::Judge }) }

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for RewindRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for RewindRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, RewindRun, End<E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let hidden = self.hidden;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Judge, Told::Ordered(RestoreOrder::Nothing)) => Next::Done(Ok(Point::Unchanged)),
            (Stage::Judge, Told::Ordered(RestoreOrder::Rewind(position))) => if hidden {
                Next::Ask(Ask::Keep { position }, RewindRun { hidden, stage: Stage::Keep { position } })
            } else {
                Next::Ask(Ask::Flush, RewindRun { hidden, stage: Stage::Flush { position } })
            },
            (Stage::Judge, Told::Ordered(RestoreOrder::Unrooted)) => Next::Done(Err(Refusal::Unfit)),
            (Stage::Flush { position }, Told::Done) =>
                Next::Ask(Ask::Keep { position }, RewindRun { hidden, stage: Stage::Keep { position } }),
            (Stage::Keep { position }, Told::Done) =>
                Next::Ask(Ask::Place, RewindRun { hidden, stage: Stage::Place { position } }),
            (Stage::Place { position }, Told::Stands { last, at }) => if last < at {
                Next::Ask(Ask::Erases, RewindRun { hidden, stage: Stage::Erases { position, at } })
            } else {
                Next::Done(Err(Refusal::Used))
            },
            (Stage::Erases { position, at }, Told::Done) =>
                Next::Ask(Ask::Name { position }, RewindRun { hidden, stage: Stage::Name { position, at } }),
            (Stage::Name { position, at }, Told::Done) => Next::Done(Ok(Point::Back { position, at })),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
