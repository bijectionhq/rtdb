//! What a restore order does, from its arrival to the writer, without the calls.
//!
//! An order is answered from its own receipt before anything is judged, so a repeat hears of the restore that it made and
//! starts no second one. Only an order without a receipt is judged, and only one that was admitted undoes anything. A refusal
//! that no repeat can escape is recorded under the order's key before it is told.
//! `verification/verus/restore_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

#[derive(Clone, Copy)]
pub struct Order {
    /// The version that the database goes back to.
    pub target: u64,
    /// The order carries a custody dependency, which needs a record of its own.
    pub custody: bool,
    /// The state that is undone is kept as a fork.
    pub keeps: bool,
}

pub enum Ask {
    /// End what another caller left pending on the head.
    Settle,
    /// Read the receipt under the order's key.
    Recorded,
    /// Read the head, and admit the order over it.
    Judge,
    /// Fork the state that is undone.
    Keep,
    /// Read the head again, which the fork of its state can have outlasted.
    Again,
    /// Park the database, and let the writer restore it.
    Seal,
    /// Read the receipt that the writer stored.
    Reread,
    /// Ask whether a repeat of the order would be refused for the same reason for ever.
    Weigh(Reason),
    /// Record under the order's key that it is over.
    GiveUp,
}

/// Why an order is refused, for a reason that can last.
#[derive(Clone, Copy)]
pub enum Reason {
    /// The hold decision names another database.
    OtherDatabase,
    /// The cut lies past the head.
    PastHead,
    /// The order would end the suspension, but nothing is undone at the head.
    AtHead,
    /// The cut is not kept, or nothing proves it.
    NoCut,
}

pub enum Told<R, S, E> {
    Done,
    /// The receipt under the order's key, if one stands there.
    Receipt(Option<R>),
    /// The order is admitted over a head whose last version is `frontier`.
    Admitted { frontier: u64, ends_suspension: bool },
    /// The act was refused for a reason that can last. Nothing was undone.
    Refused(Reason, E),
    /// Whether the head still stands where it was judged.
    Same(bool),
    Sealed(S),
    /// Two writers signed different records, and the database is closed.
    Quarantined,
    /// The answer to [`Ask::Weigh`].
    Final(bool),
    Failed(E),
}

pub enum Answer<R, S> {
    /// The restore that this order made before.
    Recorded(R),
    /// The database reads as the order asks.
    Unchanged,
    /// The writer restored the database. Its receipt, if it is read already.
    Restored(S, Option<R>),
}

pub enum Refusal<E> {
    Failed(E),
    Refused(E),
    /// The cut lies past the head. `greatest` is the last one that this order could name.
    PastHead { greatest: u64, frontier: u64 },
    /// The order would end the suspension and undo nothing.
    Suspended,
    /// The head moved while its state was forked.
    Moved,
    Quarantined,
    /// An answer belongs to another step.
    Stray,
}

/// What an admitted order asks of a head.
#[derive(Clone, Copy)]
pub enum Way {
    PastHead { greatest: u64 },
    Suspended,
    Unchanged,
    /// The writer appends one record: a marker that undoes, or a stamp at the head.
    Record,
}

enum Stage<E> {
    Settling,
    Recorded,
    Judging,
    Keeping { undoes: bool },
    Again,
    Sealing,
    Weighing(Refusal<E>),
    GivingUp(Refusal<E>),
}

/// One order on its way, waiting for one answer.
pub struct RestoreRun<S, E> {
    order: Order,
    stage: Stage<E>,
    /// What the writer sealed, once it did.
    sealed: Option<S>,
}

type End<R, S, E> = Result<Answer<R, S>, Refusal<E>>;
type Step<R, S, E> = Next<Ask, RestoreRun<S, E>, End<R, S, E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database and the order. They have no definition, so whatever is proved holds for every history.

/// Nothing that another caller left hides the head.
pub uninterp spec fn settled() -> bool;
/// `receipt` is the one that the writer stored under this order's key.
pub uninterp spec fn own<R>(receipt: R) -> bool;
/// After what was pending was settled, no receipt stood under the order's key.
pub uninterp spec fn unrecorded() -> bool;
/// The order's decision about the legal holds fits the head, whose last version is `frontier`, or ends its suspension.
pub uninterp spec fn admitted(frontier: u64, ends_suspension: bool) -> bool;
/// The state that is undone is kept.
pub uninterp spec fn kept() -> bool;
/// The head stood after the fork where it was judged.
pub uninterp spec fn same_head() -> bool;
/// The writer restored the database as `sealed` says.
pub uninterp spec fn restored<S>(sealed: S) -> bool;
/// Every repeat of the order is refused.
pub uninterp spec fn barred() -> bool;

pub open spec fn way_of(order: Order, frontier: u64, ends_suspension: bool) -> Way {
    if order.target > frontier {
        Way::PastHead { greatest: if order.custody && ends_suspension && frontier > 0 { (frontier - 1) as u64 } else { frontier } }
    } else if order.target == frontier && order.custody && ends_suspension {
        Way::Suspended
    } else if order.target == frontier && !order.custody {
        Way::Unchanged
    } else {
        Way::Record
    }
}

/// The order was admitted, and the head lets it go the way `undoes` says.
pub open spec fn goes(order: Order, undoes: bool) -> bool {
    exists|frontier: u64, ends: bool| #[trigger] admitted(frontier, ends)
        && way_of(order, frontier, ends) == if undoes { Way::Record } else { Way::Unchanged }
}

pub open spec fn answered<R, S, E>(ask: Ask, told: Told<R, S, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Settle, Told::Done) => settled(),
        (Ask::Recorded, Told::Receipt(receipt)) => match receipt {
            Some(receipt) => own(receipt),
            None => unrecorded(),
        },
        (Ask::Judge, Told::Admitted { frontier, ends_suspension }) => admitted(frontier, ends_suspension),
        (Ask::Judge, Told::Refused(..)) => true,
        (Ask::Keep, Told::Done) => kept(),
        (Ask::Again, Told::Same(same)) => same ==> same_head(),
        (Ask::Seal, Told::Sealed(sealed)) => restored(sealed),
        (Ask::Seal, Told::Refused(..)) => true,
        (Ask::Seal, Told::Quarantined) => true,
        (Ask::Reread, Told::Receipt(receipt)) => receipt matches Some(receipt) ==> own(receipt),
        (Ask::Weigh(_), Told::Final(bars)) => bars ==> barred(),
        (Ask::GiveUp, Told::Done) => true,
        _ => false,
    }
}

impl<S, E> RestoreRun<S, E> {
    pub closed spec fn wants(self) -> Order { self.order }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        let fresh = settled() && unrecorded();
        match (self.stage, ask, self.sealed) {
            (Stage::Settling, Ask::Settle, None) => true,
            (Stage::Recorded, Ask::Recorded, None) => settled(),
            (Stage::Judging, Ask::Judge, None) => fresh,
            (Stage::Keeping { undoes }, Ask::Keep, None) => fresh && self.order.keeps && goes(self.order, undoes),
            (Stage::Again, Ask::Again, None) => fresh && self.order.keeps && kept() && goes(self.order, false),
            (Stage::Sealing, Ask::Seal, None) => fresh && goes(self.order, true) && (self.order.keeps ==> kept()),
            (Stage::Sealing, Ask::Reread, Some(sealed)) =>
                fresh && goes(self.order, true) && restored(sealed) && (self.order.keeps ==> kept()),
            (Stage::Weighing(refusal), Ask::Weigh(_), None) => fresh && lasting(self.order, refusal),
            (Stage::GivingUp(refusal), Ask::GiveUp, None) => fresh && barred() && lasting(self.order, refusal),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Settling => 8,
            Stage::Recorded => 7,
            Stage::Judging => 6,
            Stage::Keeping { .. } => 5,
            Stage::Again => 4,
            Stage::Sealing => if self.sealed is None { 4 } else { 3 },
            Stage::Weighing(_) => 2,
            Stage::GivingUp(_) => 1,
        }
    }
}

/// A refusal whose reason can last, and that is true of the order.
pub open spec fn lasting<E>(order: Order, refusal: Refusal<E>) -> bool {
    match refusal {
        Refusal::Refused(_) => true,
        Refusal::PastHead { greatest, frontier } => greatest <= frontier < order.target,
        Refusal::Suspended => order.custody,
        _ => false,
    }
}

/// What the caller hears is true, and only a fresh order that was admitted undoes anything.
pub open spec fn true_of<R, S, E>(order: Order, end: End<R, S, E>) -> bool {
    match end {
        Ok(Answer::Recorded(receipt)) => own(receipt),
        Ok(Answer::Unchanged) => unrecorded() && goes(order, false) && (order.keeps ==> kept() && same_head()),
        Ok(Answer::Restored(sealed, receipt)) =>
            unrecorded() && goes(order, true) && restored(sealed) && (order.keeps ==> kept())
                && (receipt matches Some(receipt) ==> own(receipt)),
        Err(Refusal::Failed(_)) | Err(Refusal::Quarantined) => true,
        Err(Refusal::Moved) => order.keeps,
        Err(Refusal::Stray) => false,
        Err(refusal) => lasting(order, refusal),
    }
}

impl<R, S, E> Law<Ask, Told<R, S, E>, End<R, S, E>> for RestoreRun<S, E> {
    type Goal = Order;

    open spec fn goal(&self) -> Order { self.wants() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<R, S, E>) -> bool { answered(request, answer) }

    open spec fn meets(order: Order, end: End<R, S, E>) -> bool { true_of(order, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// What an admitted `order` asks of a head whose last version is `frontier`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == way_of(order, frontier, ends_suspension)))]
pub fn way(order: Order, frontier: u64, ends_suspension: bool) -> Way {
    // A stamp would move the head and undo nothing, so no restored head would end the suspension.
    let stamps_suspended = order.custody && ends_suspension;
    if order.target > frontier {
        Way::PastHead { greatest: if stamps_suspended && frontier > 0 { frontier - 1 } else { frontier } }
    } else if order.target == frontier && stamps_suspended {
        Way::Suspended
    } else if order.target == frontier && !order.custody {
        Way::Unchanged
    } else {
        Way::Record
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<R, S, E>, End<R, S, E>, RestoreRun<S, E>>(out, order),
))]
pub fn begin<R, S, E>(order: Order) -> Step<R, S, E> {
    Next::Ask(Ask::Settle, RestoreRun { order, stage: Stage::Settling, sealed: None })
}

/// The way of an order that was admitted at `frontier`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        settled() && unrecorded() && admitted(frontier, ends_suspension) ==>
            leads::<Ask, Told<R, S, E>, End<R, S, E>, RestoreRun<S, E>>(out, order),
        out matches Next::Ask(_, run) ==> run.rest() <= 5,
))]
fn go<R, S, E>(order: Order, frontier: u64, ends_suspension: bool) -> Step<R, S, E> {
    let undoes = match way(order, frontier, ends_suspension) {
        Way::PastHead { greatest } => {
            let stage = Stage::Weighing(Refusal::PastHead { greatest, frontier });
            return Next::Ask(Ask::Weigh(Reason::PastHead), RestoreRun { order, stage, sealed: None });
        }
        Way::Suspended => {
            let stage = Stage::Weighing(Refusal::Suspended);
            return Next::Ask(Ask::Weigh(Reason::AtHead), RestoreRun { order, stage, sealed: None });
        }
        Way::Unchanged => false,
        Way::Record => true,
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if admitted(frontier, ends_suspension) {
            assert(goes(order, undoes));
        }
    }
    if order.keeps {
        Next::Ask(Ask::Keep, RestoreRun { order, stage: Stage::Keeping { undoes }, sealed: None })
    } else if undoes {
        Next::Ask(Ask::Seal, RestoreRun { order, stage: Stage::Sealing, sealed: None })
    } else {
        Next::Done(Ok(Answer::Unchanged))
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<R, S, E> Plan<Ask, Told<R, S, E>, End<R, S, E>> for RestoreRun<S, E> {
    fn step(self, answer: Told<R, S, E>) -> Step<R, S, E> {
        let order = self.order;
        match (self.stage, answer, self.sealed) {
            (Stage::Weighing(refusal) | Stage::GivingUp(refusal), Told::Failed(_), _) => Next::Done(Err(refusal)),
            (_, Told::Failed(why), _) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Settling, Told::Done, _) =>
                Next::Ask(Ask::Recorded, RestoreRun { order, stage: Stage::Recorded, sealed: None }),
            (Stage::Recorded, Told::Receipt(Some(receipt)), _) => Next::Done(Ok(Answer::Recorded(receipt))),
            (Stage::Recorded, Told::Receipt(None), _) =>
                Next::Ask(Ask::Judge, RestoreRun { order, stage: Stage::Judging, sealed: None }),
            (Stage::Judging, Told::Admitted { frontier, ends_suspension }, _) => go(order, frontier, ends_suspension),
            (Stage::Judging, Told::Refused(reason, why), _) | (Stage::Sealing, Told::Refused(reason, why), None) =>
                Next::Ask(Ask::Weigh(reason), RestoreRun { order, stage: Stage::Weighing(Refusal::Refused(why)), sealed: None }),
            (Stage::Keeping { undoes: true }, Told::Done, _) =>
                Next::Ask(Ask::Seal, RestoreRun { order, stage: Stage::Sealing, sealed: None }),
            (Stage::Keeping { undoes: false }, Told::Done, _) =>
                Next::Ask(Ask::Again, RestoreRun { order, stage: Stage::Again, sealed: None }),
            (Stage::Again, Told::Same(true), _) => Next::Done(Ok(Answer::Unchanged)),
            (Stage::Again, Told::Same(false), _) => Next::Done(Err(Refusal::Moved)),
            (Stage::Sealing, Told::Sealed(sealed), None) =>
                Next::Ask(Ask::Reread, RestoreRun { order, stage: Stage::Sealing, sealed: Some(sealed) }),
            (Stage::Sealing, Told::Quarantined, None) => Next::Done(Err(Refusal::Quarantined)),
            (Stage::Sealing, Told::Receipt(receipt), Some(sealed)) => Next::Done(Ok(Answer::Restored(sealed, receipt))),
            (Stage::Weighing(refusal), Told::Final(true), _) =>
                Next::Ask(Ask::GiveUp, RestoreRun { order, stage: Stage::GivingUp(refusal), sealed: None }),
            (Stage::Weighing(refusal), Told::Final(false), _) | (Stage::GivingUp(refusal), Told::Done, _) =>
                Next::Done(Err(refusal)),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
