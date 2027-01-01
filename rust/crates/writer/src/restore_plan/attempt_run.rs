//! How a restore attempt ends, without the calls.
//!
//! A restore keeps its one record in a private segment and marks the head until it is over. An attempt ends with that
//! record committed, or with the head back at the parked base. Between the two the mark stays, and the next start ends the
//! attempt. Only a fence says whether the segment holds the record: neither a refusal of the append nor a lost answer does.
//! `verification/verus/attempt_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_run_plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_run_plan::contract::leads, vstd::prelude::*};

/// What this writer knows of the attempt's private segment.
#[derive(Clone, Copy)]
pub enum Known {
    /// None was reserved.
    Unreserved,
    /// This writer or an earlier one reserved it.
    Reserved,
    /// This writer asked for one and has no answer. It sent no record.
    Asked,
}

/// What the work before the append asks for.
pub enum Work<L, E> {
    /// A fence found the record of an earlier writer of this attempt.
    Recorded(L),
    /// The database already reads as the restore asks.
    Nothing,
    /// It was refused, and nothing was sent.
    Refused(E),
    /// The record is ready to be sent.
    Append,
}

pub enum Ask {
    /// Hand the record to the segment's writer.
    Send,
    /// Wait for the record, and fence the segment behind it.
    Land,
    /// Read from the working head whether a segment was reserved.
    Look,
    /// Close the segment, and say what it holds.
    Fence,
    /// Return the head to its parked base, past the segment that the fence found empty.
    Release,
    /// Return the head to its parked base, which no segment follows.
    Unmark,
}

pub enum Told<L, E> {
    Sent,
    /// The record is committed and the segment is closed behind it.
    Landed(L),
    /// No keeper took the record, as far as they say.
    NotTaken(E),
    /// The segment can hold the record.
    Maybe(E),
    /// The answer to [`Ask::Look`].
    Segment(bool),
    /// The answer to [`Ask::Fence`].
    Holds(bool),
    Done,
    /// The act failed, or nobody answered.
    Failed(E),
}

pub enum Ended<L> {
    Landed(L),
    /// There was nothing to do, and the head is back at its parked base.
    Unchanged,
}

pub enum Refusal<E> {
    /// Nothing was restored, and the head is back at its parked base.
    Refused(E),
    /// The record can be committed. The mark stays, and the next start finishes the restore or ends it.
    Open(E),
    /// Nothing is recorded, but the mark can still stand. The next start takes it away.
    Marked(E),
    /// There was nothing to do, but the segment holds the record of an earlier writer, which stands.
    Recorded,
    /// An answer belongs to another step.
    Stray,
}

enum Stage<E> {
    Sending,
    Landing,
    // Each carries why the attempt is declined. `None` where there was nothing to do.
    Looking(Option<E>),
    Fencing(Option<E>),
    Releasing(Option<E>),
    Unmarking(Option<E>),
}

/// The end of one attempt, waiting for one answer.
pub struct AttemptRun<E> {
    known: Known,
    stage: Stage<E>,
}

type End<L, E> = Result<Ended<L>, Refusal<E>>;
type Step<L, E> = Next<Ask, AttemptRun<E>, End<L, E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the attempt. They have no definition, so whatever is proved holds for every history.

/// No private segment of this attempt was reserved.
pub uninterp spec fn unreserved() -> bool;
/// A fence closed the private segment, and it holds nothing. It never will.
pub uninterp spec fn fenced_empty() -> bool;
/// The private segment holds the restore's record, and a fence closed it.
pub uninterp spec fn recorded() -> bool;
/// The register shows the parked base again, without a mark.
pub uninterp spec fn returned() -> bool;

/// What this writer says that it knows is so.
pub open spec fn knows(known: Known) -> bool { known is Unreserved ==> unreserved() }

pub open spec fn answered<L, E>(ask: Ask, told: Told<L, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Send, Told::Sent) => true,
        (Ask::Land, Told::Landed(_)) => recorded(),
        (Ask::Land, Told::NotTaken(_)) => true,
        (Ask::Land, Told::Maybe(_)) => true,
        (Ask::Look, Told::Segment(reserved)) => !reserved ==> unreserved(),
        (Ask::Fence, Told::Holds(holds)) => if holds { recorded() } else { fenced_empty() },
        (Ask::Release, Told::Done) => returned(),
        (Ask::Unmark, Told::Done) => returned(),
        _ => false,
    }
}

impl<E> AttemptRun<E> {
    pub closed spec fn knowledge(self) -> Known { self.known }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Sending, Ask::Send) => true,
            (Stage::Landing, Ask::Land) => true,
            (Stage::Looking(_), Ask::Look) => self.known is Asked,
            (Stage::Fencing(_), Ask::Fence) => true,
            (Stage::Releasing(_), Ask::Release) => fenced_empty(),
            (Stage::Unmarking(_), Ask::Unmark) => unreserved(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Sending => 5,
            Stage::Landing => 4,
            Stage::Looking(_) => 3,
            Stage::Fencing(_) => 2,
            Stage::Releasing(_) => 1,
            Stage::Unmarking(_) => 1,
        }
    }

    pub closed spec fn failed_step<L>(self, answer: Told<L, E>, out: Step<L, E>) -> bool {
        &&& ((self.stage, answer) matches (Stage::Landing, Told::Maybe(cause))
            ==> out == Next::<Ask, AttemptRun<E>, End<L, E>>::Done(Err(Refusal::Open(cause))))
        &&& ((self.stage, answer) matches (Stage::Landing, Told::Failed(cause))
            ==> out == Next::<Ask, AttemptRun<E>, End<L, E>>::Done(Err(Refusal::Open(cause))))
        &&& ((self.stage, answer) matches (Stage::Fencing(_), Told::Failed(cause))
            ==> out == Next::<Ask, AttemptRun<E>, End<L, E>>::Done(Err(Refusal::Open(cause))))
        &&& ((self.stage, answer) matches (Stage::Looking(_), Told::Failed(cause))
            ==> out == Next::<Ask, AttemptRun<E>, End<L, E>>::Done(Err(Refusal::Marked(cause))))
        &&& ((self.stage, answer) matches (Stage::Releasing(_), Told::Failed(cause))
            ==> out == Next::<Ask, AttemptRun<E>, End<L, E>>::Done(Err(Refusal::Marked(cause))))
        &&& ((self.stage, answer) matches (Stage::Unmarking(_), Told::Failed(cause))
            ==> out == Next::<Ask, AttemptRun<E>, End<L, E>>::Done(Err(Refusal::Marked(cause))))
    }
}

/// Nothing of this attempt is recorded, or ever will be.
pub open spec fn void() -> bool { fenced_empty() || unreserved() }

/// Whoever hears that the attempt is over finds the record committed or the head at its base. Every other end leaves the
/// mark, and says whether the record can be there.
pub open spec fn true_of<L, E>(known: Known, end: End<L, E>) -> bool {
    match end {
        Ok(Ended::Landed(_)) => recorded(),
        Ok(Ended::Unchanged) => returned() && void(),
        Err(Refusal::Refused(_)) => returned() && void(),
        Err(Refusal::Open(_)) => true,
        Err(Refusal::Marked(_)) => void() || known is Asked,
        Err(Refusal::Recorded) => recorded(),
        Err(Refusal::Stray) => false,
    }
}

impl<L, E> Law<Ask, Told<L, E>, End<L, E>> for AttemptRun<E> {
    type Goal = Known;

    open spec fn goal(&self) -> Known { self.knowledge() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) && knows(self.knowledge()) }

    open spec fn answers(request: Ask, answer: Told<L, E>) -> bool { answered(request, answer) }

    open spec fn meets(known: Known, end: End<L, E>) -> bool { true_of(known, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// The end of an attempt whose writer knows `known` of the segment, once the `work` before the append is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures knows(known) && (work is Recorded ==> recorded()) ==> leads::<Ask, Told<L, E>, End<L, E>, AttemptRun<E>>(out, known),
))]
pub fn begin<L, E>(known: Known, work: Work<L, E>) -> Step<L, E> {
    match work {
        Work::Recorded(landed) => Next::Done(Ok(Ended::Landed(landed))),
        Work::Append => Next::Ask(Ask::Send, AttemptRun { known, stage: Stage::Sending }),
        Work::Nothing => decline(known, None),
        Work::Refused(why) => decline(known, Some(why)),
    }
}

/// Returns the head to its base, unless the segment holds the record: that attempt stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        knows(known) ==> leads::<Ask, Told<L, E>, End<L, E>, AttemptRun<E>>(out, known),
        out matches Next::Ask(_, run) ==> run.rest() <= 3,
))]
fn decline<L, E>(known: Known, why: Option<E>) -> Step<L, E> {
    match known {
        Known::Unreserved => Next::Ask(Ask::Unmark, AttemptRun { known, stage: Stage::Unmarking(why) }),
        Known::Reserved => Next::Ask(Ask::Fence, AttemptRun { known, stage: Stage::Fencing(why) }),
        Known::Asked => Next::Ask(Ask::Look, AttemptRun { known, stage: Stage::Looking(why) }),
    }
}

#[cfg(not(verus_keep_ghost))]
impl<L, E> Law<Ask, Told<L, E>, End<L, E>> for AttemptRun<E> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<L, E> Plan<Ask, Told<L, E>, End<L, E>> for AttemptRun<E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self.failed_step(answer, out),
    ))]
    fn step(self, answer: Told<L, E>) -> Step<L, E> {
        let known = self.known;
        match (self.stage, answer) {
            (Stage::Sending, Told::Sent) => Next::Ask(Ask::Land, AttemptRun { known, stage: Stage::Landing }),
            (Stage::Sending, Told::Failed(why)) | (Stage::Landing, Told::NotTaken(why)) => decline(known, Some(why)),
            (Stage::Landing, Told::Landed(landed)) => Next::Done(Ok(Ended::Landed(landed))),
            (Stage::Landing, Told::Maybe(why) | Told::Failed(why)) => Next::Done(Err(Refusal::Open(why))),
            (Stage::Looking(why), Told::Segment(true)) => Next::Ask(Ask::Fence, AttemptRun { known, stage: Stage::Fencing(why) }),
            (Stage::Looking(why), Told::Segment(false)) => Next::Ask(Ask::Unmark, AttemptRun { known, stage: Stage::Unmarking(why) }),
            (Stage::Fencing(why), Told::Holds(false)) => Next::Ask(Ask::Release, AttemptRun { known, stage: Stage::Releasing(why) }),
            (Stage::Fencing(Some(why)), Told::Holds(true)) | (Stage::Fencing(_), Told::Failed(why)) =>
                Next::Done(Err(Refusal::Open(why))),
            (Stage::Fencing(None), Told::Holds(true)) => Next::Done(Err(Refusal::Recorded)),
            (Stage::Releasing(None) | Stage::Unmarking(None), Told::Done) => Next::Done(Ok(Ended::Unchanged)),
            (Stage::Releasing(Some(why)) | Stage::Unmarking(Some(why)), Told::Done) => Next::Done(Err(Refusal::Refused(why))),
            (Stage::Looking(_) | Stage::Releasing(_) | Stage::Unmarking(_), Told::Failed(why)) =>
                Next::Done(Err(Refusal::Marked(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
