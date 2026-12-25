//! The expiry of a reserved fork, without its I/O.
//!
//! The timer, an attach and a discard compete for one register, the disposition of the fork. The timer asks for an End only
//! after the register says that the fork expired, and nothing follows an expiry (`cell_records::records::fork_step`). So an
//! attach that goes on is never cut off by it, and one that comes later hears that the fork was given up.
//! `verification/verus/expire_run` mounts this file and proves it over every order of the three.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of an expiry. `P` is a claim as it was read, and `D` the discard that took the fork.
pub enum Act<P, D> {
    /// Write the expiry where no disposition stands.
    Take,
    Look,
    /// Write the expiry over the claim, if the register still holds it as it was read.
    TakeFrom(P),
    /// End what was born under the id, or fence the id.
    End,
    /// End a marked fork that its attach cannot place any more.
    EndUnplaced,
    /// Finish the discard that took the fork.
    Discard(D),
}

/// The disposition that stands.
pub enum Found<P, D> {
    /// Nothing stands, though a write just met something.
    Missing,
    /// An attach chose its binding and does not hold its name yet, so it has moved nothing.
    Claimed(P),
    Attaching,
    Expired,
    Discarding(D),
    /// An attach or a discard finished, or the attached fork ended.
    Over,
}

/// What came of an act.
pub enum Told<P, D, F> {
    /// The register says that the fork expired.
    Taken,
    /// Another write came first.
    Moved,
    Found(Found<P, D>),
    Ended,
    /// The act left the fork as it stands.
    Left,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

/// The run knows no end of the fork. The timer comes again.
pub enum Unfinished<F> {
    /// The register moved under the expiry, or the answer belongs to another act.
    Unsettled,
    Failed(F),
}

#[derive(Clone, Copy)]
pub enum Stage {
    Taking,
    Looking,
    TakingFrom,
    Ending,
    Unplacing,
    Discarding,
}

/// An expiry that waits for the answer to one act.
pub struct ExpireRun {
    pub stage: Stage,
}

/// It ends with whether this run ended the fork.
pub type Turn<P, D, F> = Next<Act<P, D>, ExpireRun, Result<bool, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the fork. They have no definition, so whatever is proved holds for every history.

/// The register says that the fork expired. Nothing follows that.
pub uninterp spec fn expired() -> bool;
/// The register held this claim when it was read.
pub uninterp spec fn claimed<P>(claim: P) -> bool;
/// The register said that an attach goes on.
pub uninterp spec fn attaching() -> bool;
/// The register said that this discard has the fork.
pub uninterp spec fn discarding<D>(discard: D) -> bool;
/// The fork ended, or its id was fenced.
pub uninterp spec fn ended() -> bool;

pub open spec fn answered<P, D, F>(act: Act<P, D>, told: Told<P, D, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Take, Told::Taken) | (Act::TakeFrom(_), Told::Taken) => expired(),
        (Act::Take, Told::Moved) | (Act::TakeFrom(_), Told::Moved) => true,
        (Act::Look, Told::Found(Found::Claimed(claim))) => claimed(claim),
        (Act::Look, Told::Found(Found::Attaching)) => attaching(),
        (Act::Look, Told::Found(Found::Expired)) => expired(),
        (Act::Look, Told::Found(Found::Discarding(discard))) => discarding(discard),
        (Act::Look, Told::Found(_)) => true,
        (Act::End, Told::Ended) | (Act::EndUnplaced, Told::Ended) | (Act::Discard(_), Told::Ended) => ended(),
        (Act::End, Told::Left) | (Act::EndUnplaced, Told::Left) => true,
        _ => false,
    }
}

pub open spec fn next<P, D, F>(act: Act<P, D>, stage: Stage) -> Turn<P, D, F> { Next::Ask(act, ExpireRun { stage }) }

pub open spec fn ends<P, D, F>(end: Result<bool, Unfinished<F>>) -> Turn<P, D, F> { Next::Done(end) }

/// What follows an answer.
pub open spec fn follows<P, D, F>(stage: Stage, told: Told<P, D, F>) -> Turn<P, D, F> {
    match (stage, told) {
        (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
        (Stage::Taking, Told::Taken) | (Stage::TakingFrom, Told::Taken) => next(Act::End, Stage::Ending),
        (Stage::Taking, Told::Moved) => next(Act::Look, Stage::Looking),
        (Stage::Looking, Told::Found(found)) => match found {
            Found::Missing => ends(Err(Unfinished::Unsettled)),
            Found::Claimed(claim) => next(Act::TakeFrom(claim), Stage::TakingFrom),
            Found::Attaching => next(Act::EndUnplaced, Stage::Unplacing),
            Found::Expired => next(Act::End, Stage::Ending),
            Found::Discarding(discard) => next(Act::Discard(discard), Stage::Discarding),
            Found::Over => ends(Ok(false)),
        },
        (Stage::Ending, Told::Ended) | (Stage::Unplacing, Told::Ended) | (Stage::Discarding, Told::Ended) => ends(Ok(true)),
        (Stage::Ending, Told::Left) | (Stage::Unplacing, Told::Left) => ends(Ok(false)),
        _ => ends(Err(Unfinished::Unsettled)),
    }
}

impl ExpireRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<P, D>(self, act: Act<P, D>) -> bool {
        match (self.stage, act) {
            (Stage::Taking, Act::Take) => true,
            (Stage::Looking, Act::Look) => true,
            (Stage::TakingFrom, Act::TakeFrom(claim)) => claimed(claim),
            (Stage::Ending, Act::End) => expired(),
            (Stage::Unplacing, Act::EndUnplaced) => attaching(),
            (Stage::Discarding, Act::Discard(discard)) => discarding(discard),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        match self.stage {
            Stage::Taking => (3, 0),
            Stage::Looking => (2, 0),
            Stage::TakingFrom => (1, 0),
            _ => (0, 0),
        }
    }
}

impl<P, D, F> Law<Act<P, D>, Told<P, D, F>, Result<bool, Unfinished<F>>> for ExpireRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<P, D>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<P, D>, answer: Told<P, D, F>) -> bool { answered(request, answer) }

    /// The timer is told "done" only of a fork that ended.
    open spec fn meets(goal: (), end: Result<bool, Unfinished<F>>) -> bool { end matches Ok(done) && done ==> ended() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<P, D>, Told<P, D, F>, Result<bool, Unfinished<F>>, ExpireRun>(out, ()),
        out == next::<P, D, F>(Act::Take, Stage::Taking),
))]
pub fn begin<P, D, F>() -> Turn<P, D, F> {
    Next::Ask(Act::Take, ExpireRun { stage: Stage::Taking })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ExpireRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<P, D>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<P, D>, Told<P, D, F>, Result<bool, Unfinished<F>>, ExpireRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == follows(self.stage, told),
    ))]
    pub fn on<P, D, F>(self, told: Told<P, D, F>) -> Turn<P, D, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Taking | Stage::TakingFrom, Told::Taken) => Next::Ask(Act::End, ExpireRun { stage: Stage::Ending }),
            (Stage::Taking, Told::Moved) => Next::Ask(Act::Look, ExpireRun { stage: Stage::Looking }),
            (Stage::Looking, Told::Found(found)) => match found {
                Found::Missing => Next::Done(Err(Unfinished::Unsettled)),
                Found::Claimed(claim) => Next::Ask(Act::TakeFrom(claim), ExpireRun { stage: Stage::TakingFrom }),
                Found::Attaching => Next::Ask(Act::EndUnplaced, ExpireRun { stage: Stage::Unplacing }),
                Found::Expired => Next::Ask(Act::End, ExpireRun { stage: Stage::Ending }),
                Found::Discarding(discard) => Next::Ask(Act::Discard(discard), ExpireRun { stage: Stage::Discarding }),
                Found::Over => Next::Done(Ok(false)),
            },
            (Stage::Ending | Stage::Unplacing | Stage::Discarding, Told::Ended) => Next::Done(Ok(true)),
            (Stage::Ending | Stage::Unplacing, Told::Left) => Next::Done(Ok(false)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, D, F> Plan<Act<P, D>, Told<P, D, F>, Result<bool, Unfinished<F>>> for ExpireRun {
    fn step(self, answer: Told<P, D, F>) -> Turn<P, D, F> {
        self.on(answer)
    }
}
