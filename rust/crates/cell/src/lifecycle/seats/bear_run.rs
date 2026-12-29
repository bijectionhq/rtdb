//! How an attempt bears a database behind its edge on the parent, without its I/O. A fork, the successor of a loss and a
//! database that starts empty take the same steps from here.
//!
//! The edge keeps the files of the parent that the birth names, from before the birth is written until the parent's register
//! has the birth itself. So the edge is open first, and it closes only over a head that stands or over a birth that was given
//! up. An attempt that cannot say which of the two happened leaves it to its timer.
//!
//! A driver may give an attempt up also where a write of it can still land, or where its head may stand: to give up closes the
//! edge only over a birth that is settled, and leaves any other one to its timer.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// `E` is the edge of this attempt, and `I` the birth image that it wrote.
pub enum Act<E, I> {
    /// Open the edge behind a timer of its own. A database that starts empty has no parent and no edge.
    Open,
    /// Write the birth image.
    Write(E),
    /// Create the head over the image.
    Found(E, I),
    /// Close the edge of a birth whose head stands.
    Settle(E),
    /// Give this attempt up. Its edge closes only if the birth is settled already.
    GiveUp(E),
}

/// What came of an act. `H` is the head that was born, and `F` says why an act failed.
pub enum Told<E, I, H, F> {
    Opened(E),
    Written(E, I),
    Founded(E, H),
    /// The act failed behind the open edge, and this attempt goes no further. Its write may still land, and a head that it
    /// created may stand unread.
    Refused { edge: E, why: F },
    Settled,
    GivenUp,
    /// The answer belongs to another act.
    Odd,
    /// The act failed, and the edge, if one is open, is left to its timer without a look at the birth.
    Failed(F),
}

/// Why the attempt bore nothing that it can tell of.
pub enum Unborn<F> {
    Failed(F),
    /// The answer belongs to another act.
    Odd,
}

pub enum Stage<H, F> {
    Opening,
    Writing,
    Founding,
    /// This head was born.
    Settling(H),
    /// The attempt ends for this reason.
    GivingUp(F),
}

/// An attempt that waits for the answer to one act.
pub struct BearRun<H, F> {
    pub stage: Stage<H, F>,
}

pub type End<H, F> = Result<H, Unborn<F>>;
pub type Turn<E, I, H, F> = Next<Act<E, I>, BearRun<H, F>, End<H, F>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the attempt at hand. They have no definition, so whatever is proved holds for every history.

/// The parent keeps every file that the birth names while this edge is open.
pub uninterp spec fn edged<E>(edge: E) -> bool;
/// The image is in storage, and it is of this very birth.
pub uninterp spec fn written<I>(image: I) -> bool;
/// The head stands, and it is of this very birth.
pub uninterp spec fn founded<H>(head: H) -> bool;

pub open spec fn answered<E, I, H, F>(act: Act<E, I>, told: Told<E, I, H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (_, Told::Odd) => true,
        (Act::Open, Told::Opened(edge)) => edged(edge),
        (Act::Write(asked), Told::Written(edge, image)) => edge == asked && written(image),
        (Act::Found(asked, _), Told::Founded(edge, head)) => edge == asked && founded(head),
        (Act::Write(asked), Told::Refused { edge, .. }) => edge == asked,
        (Act::Found(asked, _), Told::Refused { edge, .. }) => edge == asked,
        (Act::Settle(_), Told::Settled) => true,
        (Act::GiveUp(_), Told::GivenUp) => true,
        _ => false,
    }
}

pub open spec fn ask<E, I, H, F>(act: Act<E, I>, stage: Stage<H, F>) -> Turn<E, I, H, F> { Next::Ask(act, BearRun { stage }) }

pub open spec fn ends<E, I, H, F>(end: End<H, F>) -> Turn<E, I, H, F> { Next::Done(end) }

impl<H, F> BearRun<H, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<E, I>(self, act: Act<E, I>) -> bool {
        match (self.stage, act) {
            (Stage::Opening, Act::Open) => true,
            (Stage::Writing, Act::Write(edge)) => edged(edge),
            (Stage::Founding, Act::Found(edge, image)) => edged(edge) && written(image),
            (Stage::Settling(head), Act::Settle(edge)) => edged(edge) && founded(head),
            (Stage::GivingUp(_), Act::GiveUp(edge)) => edged(edge),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Opening => 3,
            Stage::Writing => 2,
            Stage::Founding => 1,
            _ => 0,
        })
    }
}

impl<E, I, H, F> Law<Act<E, I>, Told<E, I, H, F>, End<H, F>> for BearRun<H, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<E, I>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<E, I>, answer: Told<E, I, H, F>) -> bool { answered(request, answer) }

    /// The caller hears of a head only when it stands.
    open spec fn meets(goal: (), end: End<H, F>) -> bool { end matches Ok(head) ==> founded(head) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Opens the edge before writing the birth image.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<E, I>, Told<E, I, H, F>, End<H, F>, BearRun<H, F>>(out, ()),
        out == ask::<E, I, H, F>(Act::Open, Stage::Opening),
))]
pub fn begin<E, I, H, F>() -> Turn<E, I, H, F> {
    Next::Ask(Act::Open, BearRun { stage: Stage::Opening })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<H, F> BearRun<H, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<E, I>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<E, I>, Told<E, I, H, F>, End<H, F>, BearRun<H, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Opening, Told::Opened(edge)) => out == ask::<E, I, H, F>(Act::Write(edge), Stage::Writing),
                (Stage::Writing, Told::Written(edge, image)) =>
                    out == ask::<E, I, H, F>(Act::Found(edge, image), Stage::Founding),
                (Stage::Founding, Told::Founded(edge, head)) =>
                    out == ask::<E, I, H, F>(Act::Settle(edge), Stage::Settling(head)),
                (Stage::Writing | Stage::Founding, Told::Refused { edge, why }) =>
                    out == ask::<E, I, H, F>(Act::GiveUp(edge), Stage::GivingUp(why)),
                (Stage::Settling(head), Told::Settled) => out == ends::<E, I, H, F>(Ok(head)),
                (Stage::GivingUp(why), Told::GivenUp) => out == ends::<E, I, H, F>(Err(Unborn::Failed(why))),
                (_, Told::Failed(why)) => out == ends::<E, I, H, F>(Err(Unborn::Failed(why))),
                _ => out == ends::<E, I, H, F>(Err(Unborn::Odd)),
            },
    ))]
    pub fn on<E, I>(self, told: Told<E, I, H, F>) -> Turn<E, I, H, F> {
        match (self.stage, told) {
            (Stage::Opening, Told::Opened(edge)) =>
                Next::Ask(Act::Write(edge), BearRun { stage: Stage::Writing }),
            (Stage::Writing, Told::Written(edge, image)) =>
                Next::Ask(Act::Found(edge, image), BearRun { stage: Stage::Founding }),
            (Stage::Founding, Told::Founded(edge, head)) =>
                Next::Ask(Act::Settle(edge), BearRun { stage: Stage::Settling(head) }),
            (Stage::Writing | Stage::Founding, Told::Refused { edge, why }) =>
                Next::Ask(Act::GiveUp(edge), BearRun { stage: Stage::GivingUp(why) }),
            (Stage::Settling(head), Told::Settled) => Next::Done(Ok(head)),
            (Stage::GivingUp(why), Told::GivenUp) => Next::Done(Err(Unborn::Failed(why))),
            // The edge stays open until its timer, which reads what became of the birth.
            (_, Told::Failed(why)) => Next::Done(Err(Unborn::Failed(why))),
            (_, _) => Next::Done(Err(Unborn::Odd)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<E, I, H, F> Law<Act<E, I>, Told<E, I, H, F>, End<H, F>> for BearRun<H, F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, BearRun, End, Law, Told};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<E, I, H, F> Law<Act<E, I>, Told<E, I, H, F>, End<H, F>> for BearRun<H, F> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<E, I>) -> bool { false }
            open spec fn answers(_request: Act<E, I>, _answer: Told<E, I, H, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: End<H, F>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<E, I, H, F> Plan<Act<E, I>, Told<E, I, H, F>, End<H, F>> for BearRun<H, F> {
    fn step(self, answer: Told<E, I, H, F>) -> Turn<E, I, H, F> {
        self.on(answer)
    }
}
