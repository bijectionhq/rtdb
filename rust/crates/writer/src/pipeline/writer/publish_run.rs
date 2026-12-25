//! The order of one Publish, without its reads and its append.
//!
//! A publication is decided once. So each run looks first for the decision of an earlier one and gives that back. The other
//! half is what a caller hears of a failure: that nothing was applied, or that this is open. The step that failed settles
//! which. A run that is dropped breaks no promise, so no due stands before it: it leaves uploaded objects that no root names,
//! which the collection removes, or a decision that the next run finds. `verification/verus/publish_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Outcome, Plan};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_effects::plan::contract::{Law, leads};

/// What the run asks of the writer. `T` is what the caller asked for, and `D` the decision that is ready to be sent.
pub enum Ask<T, D> {
    /// Look for the decision of an earlier send, with evidence that the log has no newer end.
    Lookup,
    /// A decision stands. Finish the erasure that it owes, and retire the payload keys that no root holds.
    Settle,
    /// This log holds no decision. Check that none was lost with an earlier history, then the caller's order, and assemble the
    /// staged parts.
    Prepare(T),
    /// Append the decision.
    Decide(D),
    /// Retire the payload keys that the new root let go.
    Retire,
}

/// What a sent decision gave.
pub struct Decided<R> {
    pub receipt: R,
    /// The caller asks again with more evidence. The writer only judged the publication, so there is nothing to settle.
    pub again: bool,
}

/// `Unknown` says that an earlier send may have been applied, or this one. The other failures exclude both.
pub enum Told<R, D, E> {
    Found(Outcome<Option<R>, E, E>),
    Prepared(Outcome<D, E, E>),
    Decided(Outcome<Decided<R>, E, E>),
    /// The answer to [`Ask::Settle`] and to [`Ask::Retire`].
    Settled(Outcome<(), E, E>),
}

/// Why the caller gets no receipt.
pub enum Refusal<E> {
    /// Nothing was sent, and no earlier send was applied.
    NotSent(E),
    /// The writer turned the decision down, and no earlier send was applied.
    TurnedDown(E),
    /// Nothing says whether a send was applied.
    Open(E),
    /// The publication has its answer, and what the writer owes for it isn't finished. The next send finds the answer.
    Unsettled(E),
    /// An answer belongs to another request.
    Stray,
}

/// A Publish that waits for one answer.
pub enum PublishRun<T, R> {
    Looking { terms: T },
    Preparing,
    Deciding,
    /// The publication has this receipt, and the writer cleans up after it. `fresh` when this run sent the decision.
    Settling { receipt: R, fresh: bool },
}

type Step<T, R, D, E> = Next<Ask<T, D>, PublishRun<T, R>, Result<R, Refusal<E>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the publication at hand. They have no definition, so whatever is proved holds for every log.

/// A send of this publication before this run's was applied.
pub uninterp spec fn earlier() -> bool;
/// The database continues a lost history, so the lookup of this log finds nothing of a send that was applied there.
pub uninterp spec fn lost() -> bool;
/// The decision that this run sent was applied.
pub uninterp spec fn applied() -> bool;
/// The receipt is the answer to this publication: what the log recorded, or a refusal that no record needs.
pub uninterp spec fn answer_of<R>(receipt: R) -> bool;
/// The writer judged the publication so for want of evidence, and recorded nothing.
pub uninterp spec fn judged<R>(receipt: R) -> bool;
/// The caller's order was checked, and the decision is the one for its parts.
pub uninterp spec fn admitted<D>(decision: D) -> bool;
/// The writer finished what the standing decision owes.
pub uninterp spec fn settled() -> bool;

/// Neither done nor open.
pub open spec fn excluded<X, E>(outcome: Outcome<X, E, E>) -> bool { outcome is Refused || outcome is NotDone }

pub open spec fn answered<T, R, D, E>(ask: Ask<T, D>, told: Told<R, D, E>) -> bool {
    match (ask, told) {
        (Ask::Lookup, Told::Found(outcome)) => {
            &&& outcome matches Outcome::Done(Some(receipt)) ==> answer_of(receipt) && earlier()
            &&& outcome matches Outcome::Done(None) ==> !earlier() || lost()
            &&& excluded(outcome) ==> !earlier()
        }
        (Ask::Prepare(_), Told::Prepared(outcome)) => {
            &&& outcome matches Outcome::Done(decision) ==> admitted(decision) && !earlier()
            &&& excluded(outcome) ==> !earlier()
        }
        (Ask::Decide(_), Told::Decided(outcome)) => {
            &&& outcome matches Outcome::Done(decided) ==> if decided.again { judged(decided.receipt) } else { answer_of(decided.receipt) }
            &&& excluded(outcome) ==> !applied()
        }
        (Ask::Settle, Told::Settled(outcome)) => outcome is Done ==> settled(),
        (Ask::Retire, Told::Settled(outcome)) => outcome is Done ==> settled(),
        _ => false,
    }
}

impl<T, R> PublishRun<T, R> {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub open spec fn asks<D>(self, ask: Ask<T, D>) -> bool {
        match (self, ask) {
            (PublishRun::Looking { .. }, Ask::Lookup) => true,
            (PublishRun::Preparing, Ask::Prepare(_)) => !earlier() || lost(),
            (PublishRun::Deciding, Ask::Decide(decision)) => !earlier() && admitted(decision),
            (PublishRun::Settling { receipt, fresh }, Ask::Settle) => !fresh && answer_of(receipt),
            (PublishRun::Settling { receipt, fresh }, Ask::Retire) => fresh && answer_of(receipt),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self {
            PublishRun::Looking { .. } => 3,
            PublishRun::Preparing => 2,
            PublishRun::Deciding => 1,
            PublishRun::Settling { .. } => 0,
        })
    }
}

impl<T, R, D, E> Law<Ask<T, D>, Told<R, D, E>, Result<R, Refusal<E>>> for PublishRun<T, R> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask<T, D>) -> bool { self.asks(request) }

    open spec fn answers(request: Ask<T, D>, answer: Told<R, D, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<R, Refusal<E>>) -> bool {
        match end {
            Ok(receipt) => (answer_of(receipt) && settled()) || judged(receipt),
            Err(Refusal::NotSent(_)) => !earlier(),
            Err(Refusal::TurnedDown(_)) => !earlier() && !applied(),
            Err(Refusal::Open(_)) | Err(Refusal::Unsettled(_)) => true,
            Err(Refusal::Stray) => false,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {

// `rtdb_effects::plan::Outcome` is not yet opted into Cargo Verus; this external `Law` impl keeps
// `impl Plan` typechecking under Cargo Verus while `verification/verus/publish_run` verifies it.
#[verifier::external]
impl<T, R, D, E> rtdb_effects::plan::contract::Law<Ask<T, D>, Told<R, D, E>, Result<R, Refusal<E>>> for PublishRun<T, R> {
    type Goal = ();
    open spec fn goal(&self) -> () { () }
    open spec fn awaits(&self, _request: Ask<T, D>) -> bool { false }
    open spec fn answers(_request: Ask<T, D>, _answer: Told<R, D, E>) -> bool { false }
    open spec fn meets(_goal: (), _end: Result<R, Refusal<E>>) -> bool { true }
    open spec fn left(&self) -> (nat, nat) { (0, 0) }
}

}

/// Starts with the lookup, whatever an earlier run left behind.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Ask<T, D>, Told<R, D, E>, Result<R, Refusal<E>>, PublishRun<T, R>>(out, ()),
        out matches Next::Ask(ask, _) && ask is Lookup,
))]
pub fn begin<T, R, D, E>(terms: T) -> Step<T, R, D, E> { Next::Ask(Ask::Lookup, PublishRun::Looking { terms }) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<T, R, D, E> Plan<Ask<T, D>, Told<R, D, E>, Result<R, Refusal<E>>> for PublishRun<T, R> {
    fn step(self, answer: Told<R, D, E>) -> Step<T, R, D, E> {
        match (self, answer) {
            (PublishRun::Looking { terms }, Told::Found(outcome)) => match outcome {
                Outcome::Done(Some(receipt)) => Next::Ask(Ask::Settle, PublishRun::Settling { receipt, fresh: false }),
                Outcome::Done(None) => Next::Ask(Ask::Prepare(terms), PublishRun::Preparing),
                Outcome::Refused(why) | Outcome::NotDone(why) => Next::Done(Err(Refusal::NotSent(why))),
                Outcome::Unknown(why) => Next::Done(Err(Refusal::Open(why))),
            },
            (PublishRun::Preparing, Told::Prepared(outcome)) => match outcome {
                Outcome::Done(decision) => Next::Ask(Ask::Decide(decision), PublishRun::Deciding),
                Outcome::Refused(why) | Outcome::NotDone(why) => Next::Done(Err(Refusal::NotSent(why))),
                Outcome::Unknown(why) => Next::Done(Err(Refusal::Open(why))),
            },
            (PublishRun::Deciding, Told::Decided(outcome)) => match outcome {
                Outcome::Done(Decided { receipt, again }) => if again {
                    Next::Done(Ok(receipt))
                } else {
                    Next::Ask(Ask::Retire, PublishRun::Settling { receipt, fresh: true })
                },
                Outcome::Refused(why) | Outcome::NotDone(why) => Next::Done(Err(Refusal::TurnedDown(why))),
                Outcome::Unknown(why) => Next::Done(Err(Refusal::Open(why))),
            },
            (PublishRun::Settling { receipt, .. }, Told::Settled(outcome)) => match outcome {
                Outcome::Done(()) => Next::Done(Ok(receipt)),
                // Whatever kept the writer from cleaning up says nothing against the answer.
                Outcome::Refused(why) | Outcome::NotDone(why) | Outcome::Unknown(why) => Next::Done(Err(Refusal::Unsettled(why))),
            },
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
