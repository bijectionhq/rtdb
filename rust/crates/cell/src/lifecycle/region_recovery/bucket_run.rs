//! The acts by which one recovery bucket ends, without their I/O.
//!
//! The keys of a bucket seal nothing but recovery images, each image is sealed in one bucket, and no reader is admitted past the
//! bucket's expiry. So the expiry is the one reason to keep the keys, and the witness holds it with the bucket. No head of a
//! database names one. The keys go only once that expiry has passed for certain, and the bucket is closed only once the keys are
//! gone in both regions. What gave no answer counts as a reason to keep. `verification/verus/bucket_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act on a bucket. `E` is the bucket as an expired one, `D` as one without keys.
pub enum Act<E, D> {
    /// Judge the bucket's expiry by a round of the keepers' clock.
    Judge,
    /// Destroy the bucket's keys in both regions.
    Destroy(E),
    /// Close the bucket in the witness.
    Close(D),
}

pub enum Told<E, D, F> {
    /// The expiry has passed for certain.
    Expired(E),
    /// The expiry has not passed, or the round can't tell.
    Lives,
    /// Both regions answered that every key is gone.
    Destroyed(D),
    Closed,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum End {
    /// The keys stay.
    Kept,
    /// The keys are gone and the bucket is closed.
    Closed,
}

pub enum Unfinished<F> {
    /// A repeat goes on.
    Failed(F),
    /// The answer belongs to another act.
    Unsettled,
}

pub enum Stage {
    Judging,
    Destroying,
    Closing,
}

/// The end of one bucket that waits for the answer to one act.
pub struct BucketRun {
    pub stage: Stage,
}

pub type Turn<E, D, F> = Next<Act<E, D>, BucketRun, Result<End, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the bucket. They have no definition, so whatever is proved holds for every history.

/// The expiry of the bucket has passed for certain, so no reader is admitted to an image in it any more.
pub uninterp spec fn past<E>(bucket: E) -> bool;
/// Both regions answered that the keys are gone.
pub uninterp spec fn keyless<D>(bucket: D) -> bool;
/// The witness has the bucket closed.
pub uninterp spec fn closed() -> bool;

pub open spec fn answered<E, D, F>(act: Act<E, D>, told: Told<E, D, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Judge, Told::Expired(bucket)) => past(bucket),
        (Act::Judge, Told::Lives) => true,
        (Act::Destroy(_), Told::Destroyed(bucket)) => keyless(bucket),
        (Act::Close(_), Told::Closed) => closed(),
        _ => false,
    }
}

pub open spec fn next<E, D, F>(act: Act<E, D>, stage: Stage) -> Turn<E, D, F> { Next::Ask(act, BucketRun { stage }) }

pub open spec fn ends<E, D, F>(end: Result<End, Unfinished<F>>) -> Turn<E, D, F> { Next::Done(end) }

impl BucketRun {
    pub open spec fn follows<E, D, F>(self, told: Told<E, D, F>) -> Turn<E, D, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Judging, Told::Expired(bucket)) => next(Act::Destroy(bucket), Stage::Destroying),
            (Stage::Judging, Told::Lives) => ends(Ok(End::Kept)),
            (Stage::Destroying, Told::Destroyed(bucket)) => next(Act::Close(bucket), Stage::Closing),
            (Stage::Closing, Told::Closed) => ends(Ok(End::Closed)),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<E, D>(self, act: Act<E, D>) -> bool {
        match (self.stage, act) {
            (Stage::Judging, Act::Judge) => true,
            (Stage::Destroying, Act::Destroy(bucket)) => past(bucket),
            (Stage::Closing, Act::Close(bucket)) => keyless(bucket),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Judging => 3,
            Stage::Destroying => 2,
            Stage::Closing => 1,
        })
    }
}

impl<E, D, F> Law<Act<E, D>, Told<E, D, F>, Result<End, Unfinished<F>>> for BucketRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<E, D>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<E, D>, answer: Told<E, D, F>) -> bool { answered(request, answer) }

    /// A bucket is told as closed only once the witness has it so.
    open spec fn meets(goal: (), end: Result<End, Unfinished<F>>) -> bool { end == Ok::<End, Unfinished<F>>(End::Closed) ==> closed() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins with the expiry of one bucket.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<E, D>, Told<E, D, F>, Result<End, Unfinished<F>>, BucketRun>(out, ()),
        out == next::<E, D, F>(Act::Judge, Stage::Judging),
))]
pub fn begin<E, D, F>() -> Turn<E, D, F> {
    Next::Ask(Act::Judge, BucketRun { stage: Stage::Judging })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl BucketRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<E, D>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<E, D>, Told<E, D, F>, Result<End, Unfinished<F>>, BucketRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<E, D, F>(self, told: Told<E, D, F>) -> Turn<E, D, F> {
        match (self.stage, told) {
            // Keys that may still be there keep the bucket open, so the next pass finds it.
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Judging, Told::Expired(bucket)) => Next::Ask(Act::Destroy(bucket), BucketRun { stage: Stage::Destroying }),
            (Stage::Judging, Told::Lives) => Next::Done(Ok(End::Kept)),
            (Stage::Destroying, Told::Destroyed(bucket)) => Next::Ask(Act::Close(bucket), BucketRun { stage: Stage::Closing }),
            (Stage::Closing, Told::Closed) => Next::Done(Ok(End::Closed)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<E, D, F> Law<Act<E, D>, Told<E, D, F>, Result<End, Unfinished<F>>> for BucketRun {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, BucketRun, End, Law, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<E, D, F> Law<Act<E, D>, Told<E, D, F>, Result<End, Unfinished<F>>> for BucketRun {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<E, D>) -> bool { false }
            open spec fn answers(_request: Act<E, D>, _answer: Told<E, D, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<End, Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<E, D, F> Plan<Act<E, D>, Told<E, D, F>, Result<End, Unfinished<F>>> for BucketRun {
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out => ensures out == self.follows(answer)))]
    fn step(self, answer: Told<E, D, F>) -> Turn<E, D, F> {
        self.on(answer)
    }
}
