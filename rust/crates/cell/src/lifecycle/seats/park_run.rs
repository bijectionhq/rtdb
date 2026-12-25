//! The acts of one park, without their I/O.
//!
//! A park rolls a segment that is due, cuts a root under a fence, and seals it. The writer that was fenced gives its seat up
//! before anybody hears how the park ended, and the segment that it left is dropped only once its end is on record.
//! `verification/verus/park_run` mounts this file. `tenure` says which writer a controlled park may still act on.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of a park. `P` is a writer that is ready to park, `C` the root that it cut under its fence and `D` the sealed head.
pub enum Act<P, C, D> {
    /// Roll a segment that is due.
    Roll,
    /// Read the head, and whether the writer that is held may park. `Some`: what the attempt before read.
    Prepare(Option<P>),
    /// Stop the writer, cut a root and fence the segment.
    Cut(P),
    Seal(C),
    /// Read whether nobody could cut this root again.
    Last(C),
    /// Wait after this many attempts to seal.
    Pause(u32),
    /// Give this node's seat up.
    Release,
    /// Report what the parked database owes.
    Report(D),
    /// Put the end of the parked segment on record.
    Keep(D),
    /// Drop the parked segment.
    Drop(D),
}

pub enum Rolled {
    Kept,
    InPlace,
    /// A fresh writer has the seat, which serves nobody yet.
    Reseated,
    /// This node holds no writer.
    Gone,
}

/// What came of an act. `F` says why one failed.
pub enum Told<P, C, D, F> {
    Rolled(Rolled),
    /// The log has no room for a roll, and the writer is held as before.
    Spent(F),
    /// `idle`: nothing but the idle database asks for the park.
    Ready { ready: P, idle: bool },
    /// The head left the writer that is held.
    Left(F),
    Cut(C),
    /// The recovery image was refused before any fence.
    Uncertified(F),
    /// The segment took no record any more, before any fence.
    Expired(P, F),
    Refused(F),
    Sealed(D),
    /// `passing`: the failure can pass.
    Unsealed { cut: C, why: F, passing: bool },
    Last { cut: C, last: bool },
    Paused,
    Released,
    Reported(D),
    Kept(D),
    Dropped(D),
    Failed(F),
}

pub enum Unfinished<F> {
    NotHeld,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

/// What follows once the seat is given up.
pub enum Then<D, F> {
    Settle(D),
    Fail(F),
}

pub enum Stage<P, C, D, F> {
    /// `Some`: the segment expired under the first attempt.
    Rolling(Option<(P, F)>),
    /// `reseated`: a roll of this park left a writer that serves nobody.
    Preparing { again: bool, reseated: bool },
    Cutting { again: bool, idle: bool },
    Sealing,
    Asking(F),
    Pausing(C),
    Releasing(Then<D, F>),
    Reporting,
    Keeping,
    Dropping,
}

pub struct ParkRun<P, C, D, F> {
    /// The attempt to seal that is on its way, or the next one.
    pub attempt: u32,
    pub most: u32,
    pub stage: Stage<P, C, D, F>,
}

pub type Turn<P, C, D, F> = Next<Act<P, C, D>, ParkRun<P, C, D, F>, Result<D, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// This node gave its seat up.
pub uninterp spec fn vacant() -> bool;
/// The writer of `cut` cut its root and fenced its segment at the end of that root.
pub uninterp spec fn fenced<C>(cut: C) -> bool;
/// The seal of `parked` landed.
pub uninterp spec fn landed<D>(parked: D) -> bool;
/// What the database of `parked` owes is reported.
pub uninterp spec fn reported<D>(parked: D) -> bool;
/// The end of the segment that `parked` left is on record.
pub uninterp spec fn evident<D>(parked: D) -> bool;

pub open spec fn answered<P, C, D, F>(act: Act<P, C, D>, told: Told<P, C, D, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Roll, Told::Rolled(_) | Told::Spent(_)) => true,
        (Act::Prepare(_), Told::Ready { .. } | Told::Left(_)) => true,
        (Act::Cut(_), Told::Cut(cut)) => fenced(cut),
        (Act::Cut(_), Told::Uncertified(_) | Told::Expired(..) | Told::Refused(_)) => true,
        (Act::Seal(_), Told::Sealed(parked)) => landed(parked),
        (Act::Seal(before), Told::Unsealed { cut, .. }) => cut == before,
        (Act::Last(before), Told::Last { cut, .. }) => cut == before,
        (Act::Pause(_), Told::Paused) => true,
        (Act::Release, Told::Released) => vacant(),
        (Act::Report(before), Told::Reported(parked)) => parked == before && reported(parked),
        (Act::Keep(before), Told::Kept(parked)) => parked == before && evident(parked),
        (Act::Drop(before), Told::Dropped(parked)) => parked == before,
        _ => false,
    }
}

pub open spec fn ends<P, C, D, F>(end: Result<D, Unfinished<F>>) -> Turn<P, C, D, F> { Next::Done(end) }

pub open spec fn goes<P, C, D, F>(attempt: u32, most: u32, act: Act<P, C, D>, stage: Stage<P, C, D, F>) -> Turn<P, C, D, F> {
    Next::Ask(act, ParkRun { attempt, most, stage })
}

impl<P, C, D, F> ParkRun<P, C, D, F> {
    pub open spec fn goes(self, act: Act<P, C, D>, stage: Stage<P, C, D, F>) -> Turn<P, C, D, F> {
        goes(self.attempt, self.most, act, stage)
    }

    pub open spec fn follows(self, told: Told<P, C, D, F>) -> Turn<P, C, D, F> {
        match (self.stage, told) {
            (Stage::Preparing { again, reseated }, Told::Failed(why)) => if again || reseated {
                self.goes(Act::Release, Stage::Releasing(Then::Fail(why)))
            } else {
                ends(Err(Unfinished::Failed(why)))
            },
            (Stage::Cutting { .. }, Told::Failed(why)) => self.goes(Act::Release, Stage::Releasing(Then::Fail(why))),
            (Stage::Sealing | Stage::Asking(_) | Stage::Pausing(_), Told::Failed(why)) =>
                self.goes(Act::Release, Stage::Releasing(Then::Fail(why))),
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Pausing(cut), Told::Paused) => if self.attempt < self.most {
                goes((self.attempt + 1) as u32, self.most, Act::Seal(cut), Stage::Sealing)
            } else {
                ends(Err(Unfinished::Unsettled))
            },
            (Stage::Rolling(why), Told::Rolled(rolled)) => match (why, rolled) {
                (None, Rolled::Gone) => ends(Err(Unfinished::NotHeld)),
                (None, Rolled::Reseated) => self.goes(Act::Prepare(None), Stage::Preparing { again: false, reseated: true }),
                (None, _) => self.goes(Act::Prepare(None), Stage::Preparing { again: false, reseated: false }),
                (Some((ready, _)), Rolled::Reseated | Rolled::InPlace) =>
                    self.goes(Act::Prepare(Some(ready)), Stage::Preparing { again: true, reseated: true }),
                (Some((_, why)), _) => ends(Err(Unfinished::Failed(why))),
            },
            (Stage::Rolling(None), Told::Spent(_)) =>
                self.goes(Act::Prepare(None), Stage::Preparing { again: false, reseated: false }),
            (Stage::Rolling(Some(_)), Told::Spent(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Preparing { again, .. }, Told::Ready { ready, idle }) =>
                self.goes(Act::Cut(ready), Stage::Cutting { again, idle }),
            (Stage::Preparing { .. }, Told::Left(why)) => self.goes(Act::Release, Stage::Releasing(Then::Fail(why))),
            (Stage::Cutting { .. }, Told::Uncertified(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Cutting { again, idle }, Told::Expired(ready, why)) => if idle && !again {
                self.goes(Act::Roll, Stage::Rolling(Some((ready, why))))
            } else {
                self.goes(Act::Release, Stage::Releasing(Then::Fail(why)))
            },
            (Stage::Cutting { .. }, Told::Refused(why)) => self.goes(Act::Release, Stage::Releasing(Then::Fail(why))),
            (Stage::Cutting { .. }, Told::Cut(cut)) => self.goes(Act::Seal(cut), Stage::Sealing),
            (Stage::Sealing, Told::Sealed(sealed)) => self.goes(Act::Release, Stage::Releasing(Then::Settle(sealed))),
            (Stage::Sealing, Told::Unsealed { cut, why, passing }) => if passing && self.attempt < self.most {
                self.goes(Act::Last(cut), Stage::Asking(why))
            } else {
                self.goes(Act::Release, Stage::Releasing(Then::Fail(why)))
            },
            (Stage::Asking(why), Told::Last { cut, last }) => if last {
                self.goes(Act::Pause(self.attempt), Stage::Pausing(cut))
            } else {
                self.goes(Act::Release, Stage::Releasing(Then::Fail(why)))
            },
            (Stage::Releasing(then), Told::Released) => match then {
                Then::Settle(sealed) => self.goes(Act::Report(sealed), Stage::Reporting),
                Then::Fail(why) => ends(Err(Unfinished::Failed(why))),
            },
            (Stage::Reporting, Told::Reported(sealed)) => self.goes(Act::Keep(sealed), Stage::Keeping),
            (Stage::Keeping, Told::Kept(sealed)) => self.goes(Act::Drop(sealed), Stage::Dropping),
            (Stage::Dropping, Told::Dropped(sealed)) => ends(Ok(sealed)),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act<P, C, D>) -> bool {
        match (self.stage, act) {
            (Stage::Rolling(_), Act::Roll) | (Stage::Preparing { .. }, Act::Prepare(_)) => true,
            (Stage::Cutting { .. }, Act::Cut(_)) => true,
            (Stage::Sealing, Act::Seal(cut)) | (Stage::Asking(_), Act::Last(cut)) => fenced(cut),
            (Stage::Pausing(cut), Act::Pause(_)) => fenced(cut),
            (Stage::Releasing(then), Act::Release) => then matches Then::Settle(parked) ==> landed(parked),
            (Stage::Reporting, Act::Report(parked)) => vacant() && landed(parked),
            (Stage::Keeping, Act::Keep(parked)) => vacant() && landed(parked) && reported(parked),
            (Stage::Dropping, Act::Drop(parked)) => vacant() && landed(parked) && reported(parked) && evident(parked),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (if self.attempt < self.most { (self.most - self.attempt) as nat } else { 0 }, match self.stage {
            Stage::Rolling(None) => 14,
            Stage::Preparing { again: false, .. } => 13,
            Stage::Cutting { again: false, .. } => 12,
            Stage::Rolling(Some(_)) => 11,
            Stage::Preparing { again: true, .. } => 10,
            Stage::Cutting { again: true, .. } => 9,
            Stage::Sealing => 8,
            Stage::Asking(_) => 7,
            Stage::Pausing(_) => 6,
            Stage::Releasing(_) => 5,
            Stage::Reporting => 4,
            Stage::Keeping => 3,
            Stage::Dropping => 2,
        })
    }
}

impl<P, C, D, F> Law<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>> for ParkRun<P, C, D, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<P, C, D>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<P, C, D>, answer: Told<P, C, D, F>) -> bool { answered(request, answer) }

    /// A caller hears of a parked head only once the end of the segment that it left is on record.
    open spec fn meets(goal: (), end: Result<D, Unfinished<F>>) -> bool {
        end matches Ok(parked) ==> vacant() && landed(parked) && reported(parked) && evident(parked)
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins a park that seals its root at most `most` times.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>, ParkRun<P, C, D, F>>(out, ()),
        out == goes::<P, C, D, F>(1, most, Act::Roll, Stage::Rolling(None)),
))]
pub fn begin<P, C, D, F>(most: u32) -> Turn<P, C, D, F> {
    Next::Ask(Act::Roll, ParkRun { attempt: 1, most, stage: Stage::Rolling(None) })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == goes::<P, C, D, F>(attempt, most, act, stage)))]
fn go<P, C, D, F>(attempt: u32, most: u32, act: Act<P, C, D>, stage: Stage<P, C, D, F>) -> Turn<P, C, D, F> {
    Next::Ask(act, ParkRun { attempt, most, stage })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, C, D, F> ParkRun<P, C, D, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<P, C, D>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>, ParkRun<P, C, D, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on(self, told: Told<P, C, D, F>) -> Turn<P, C, D, F> {
        let ParkRun { attempt, most, stage } = self;
        match (stage, told) {
            // A writer that a roll of this park seated serves nobody.
            (Stage::Preparing { again, reseated }, Told::Failed(why)) => if again || reseated {
                go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why)))
            } else {
                Next::Done(Err(Unfinished::Failed(why)))
            },
            // A fence may have been sent, so the writer never goes on.
            (Stage::Cutting { .. }, Told::Failed(why)) => go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why))),
            (Stage::Sealing | Stage::Asking(_) | Stage::Pausing(_), Told::Failed(why)) =>
                go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why))),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Pausing(cut), Told::Paused) => if attempt < most {
                go(attempt + 1, most, Act::Seal(cut), Stage::Sealing)
            } else {
                Next::Done(Err(Unfinished::Unsettled))
            },
            (Stage::Rolling(why), Told::Rolled(rolled)) => match (why, rolled) {
                (None, Rolled::Gone) => Next::Done(Err(Unfinished::NotHeld)),
                (None, Rolled::Reseated) =>
                    go(attempt, most, Act::Prepare(None), Stage::Preparing { again: false, reseated: true }),
                (None, _) => go(attempt, most, Act::Prepare(None), Stage::Preparing { again: false, reseated: false }),
                (Some((ready, _)), Rolled::Reseated | Rolled::InPlace) =>
                    go(attempt, most, Act::Prepare(Some(ready)), Stage::Preparing { again: true, reseated: true }),
                (Some((_, why)), _) => Next::Done(Err(Unfinished::Failed(why))),
            },
            // The log has no next position, or only the head versions reserved for this Park and the End are left. The roll
            // took no fence, so its writer parks on the segment that it has.
            (Stage::Rolling(None), Told::Spent(_)) =>
                go(attempt, most, Act::Prepare(None), Stage::Preparing { again: false, reseated: false }),
            (Stage::Rolling(Some(_)), Told::Spent(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Preparing { again, .. }, Told::Ready { ready, idle }) =>
                go(attempt, most, Act::Cut(ready), Stage::Cutting { again, idle }),
            (Stage::Preparing { .. }, Told::Left(why)) => go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why))),
            // No fence was sent, so the writer can go on.
            (Stage::Cutting { .. }, Told::Uncertified(why)) => Next::Done(Err(Unfinished::Failed(why))),
            // The segment expired under the park: roll onto a fresh segment of this node, and park once more.
            (Stage::Cutting { again, idle }, Told::Expired(ready, why)) => if idle && !again {
                go(attempt, most, Act::Roll, Stage::Rolling(Some((ready, why))))
            } else {
                go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why)))
            },
            (Stage::Cutting { .. }, Told::Refused(why)) => go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why))),
            (Stage::Cutting { .. }, Told::Cut(cut)) => go(attempt, most, Act::Seal(cut), Stage::Sealing),
            (Stage::Sealing, Told::Sealed(sealed)) => go(attempt, most, Act::Release, Stage::Releasing(Then::Settle(sealed))),
            (Stage::Sealing, Told::Unsealed { cut, why, passing }) => if passing && attempt < most {
                go(attempt, most, Act::Last(cut), Stage::Asking(why))
            } else {
                go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why)))
            },
            (Stage::Asking(why), Told::Last { cut, last }) => if last {
                go(attempt, most, Act::Pause(attempt), Stage::Pausing(cut))
            } else {
                go(attempt, most, Act::Release, Stage::Releasing(Then::Fail(why)))
            },
            (Stage::Releasing(then), Told::Released) => match then {
                Then::Settle(sealed) => go(attempt, most, Act::Report(sealed), Stage::Reporting),
                Then::Fail(why) => Next::Done(Err(Unfinished::Failed(why))),
            },
            (Stage::Reporting, Told::Reported(sealed)) => go(attempt, most, Act::Keep(sealed), Stage::Keeping),
            (Stage::Keeping, Told::Kept(sealed)) => go(attempt, most, Act::Drop(sealed), Stage::Dropping),
            (Stage::Dropping, Told::Dropped(sealed)) => Next::Done(Ok(sealed)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, C, D, F> Plan<Act<P, C, D>, Told<P, C, D, F>, Result<D, Unfinished<F>>> for ParkRun<P, C, D, F> {
    fn step(self, answer: Told<P, C, D, F>) -> Turn<P, C, D, F> {
        self.on(answer)
    }
}
