//! How an attempt bears a database behind its edge on the parent, without its I/O. A fork, the successor of a loss and a
//! database that starts empty take the same steps from here.
//!
//! The edge keeps the files of the parent that the birth names, from before the birth is written until the parent's register
//! has the birth itself. So the edge is open first, and it closes only over a head that stands or over a birth that was given
//! up. An attempt that cannot say which of the two happened leaves it to its timer.
//!
//! A driver may give an attempt up also where a write of it can still land, or where its head may stand: to give up closes the
//! edge only over a birth that is settled, and leaves any other one to its timer.
//!
//! A fork that is prepared for a later attach has a timer of its own, which stands before the pool is read as open: a pool that
//! retires scans the timers after its drain. Its parent is judged once more behind the open edge, because a list of the
//! parent's forks reads the parent before the edges (`RTDB.Cell.ForkList`). Its record takes the id before anything of it is
//! in storage. `verification/verus/bear_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// `E` is the edge of this attempt, and `I` the birth image that it wrote.
pub enum Act<E, I> {
    /// Arm the timer that ends a prepared fork.
    Arm,
    /// Read whether the pool still takes forks.
    AskPool,
    /// Open the edge behind a timer of its own. A database that starts empty has no parent and no edge.
    Open,
    /// Judge the parent again.
    Judge(E),
    /// Take the id with the birth record.
    Record(E),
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
    Armed,
    PoolOpen,
    Opened(E),
    Admitted(E),
    Recorded(E),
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
    Arming,
    AskingPool,
    Opening { prepares: bool },
    Judging,
    Recording,
    Writing { prepares: bool },
    Founding { prepares: bool },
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

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the attempt at hand. They have no definition, so whatever is proved holds for every history.

/// A timer ends the prepared fork if nobody attaches it.
pub uninterp spec fn timed() -> bool;
/// The pool was read as open, and that timer keeps it from now on.
pub uninterp spec fn kept_pool() -> bool;
/// The parent keeps every file that the birth names while this edge is open.
pub uninterp spec fn edged<E>(edge: E) -> bool;
/// The parent was read as one that can be forked, after the edge was open.
pub uninterp spec fn judged() -> bool;
/// The birth record of this very birth has the id.
pub uninterp spec fn recorded() -> bool;
/// The image is in storage, and it is of this very birth.
pub uninterp spec fn written<I>(image: I) -> bool;
/// The head stands, and it is of this very birth.
pub uninterp spec fn founded<H>(head: H) -> bool;

pub open spec fn answered<E, I, H, F>(act: Act<E, I>, told: Told<E, I, H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (_, Told::Odd) => true,
        (Act::Arm, Told::Armed) => timed(),
        (Act::AskPool, Told::PoolOpen) => timed() ==> kept_pool(),
        (Act::Open, Told::Opened(edge)) => edged(edge),
        (Act::Judge(asked), Told::Admitted(edge)) => edge == asked && (edged(asked) ==> judged()),
        (Act::Record(asked), Told::Recorded(edge)) => edge == asked && recorded(),
        (Act::Write(asked), Told::Written(edge, image)) => edge == asked && written(image),
        (Act::Found(asked, _), Told::Founded(edge, head)) => edge == asked && founded(head),
        (Act::Judge(asked), Told::Refused { edge, .. }) => edge == asked,
        (Act::Record(asked), Told::Refused { edge, .. }) => edge == asked,
        (Act::Write(asked), Told::Refused { edge, .. }) => edge == asked,
        (Act::Found(asked, _), Told::Refused { edge, .. }) => edge == asked,
        (Act::Settle(_), Told::Settled) => true,
        (Act::GiveUp(_), Told::GivenUp) => true,
        _ => false,
    }
}

pub open spec fn ask<E, I, H, F>(act: Act<E, I>, stage: Stage<H, F>) -> Turn<E, I, H, F> { Next::Ask(act, BearRun { stage }) }

pub open spec fn ends<E, I, H, F>(end: End<H, F>) -> Turn<E, I, H, F> { Next::Done(end) }

/// What a prepared fork has before anything of it is in storage.
pub open spec fn admitted(prepares: bool) -> bool { prepares ==> kept_pool() && judged() && recorded() }

impl<H, F> BearRun<H, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<E, I>(self, act: Act<E, I>) -> bool {
        match (self.stage, act) {
            (Stage::Arming, Act::Arm) => true,
            (Stage::AskingPool, Act::AskPool) => timed(),
            (Stage::Opening { prepares }, Act::Open) => prepares ==> kept_pool(),
            (Stage::Judging, Act::Judge(edge)) => edged(edge) && kept_pool(),
            (Stage::Recording, Act::Record(edge)) => edged(edge) && kept_pool() && judged(),
            (Stage::Writing { prepares }, Act::Write(edge)) => edged(edge) && admitted(prepares),
            (Stage::Founding { prepares }, Act::Found(edge, image)) => edged(edge) && admitted(prepares) && written(image),
            (Stage::Settling(head), Act::Settle(edge)) => edged(edge) && founded(head),
            (Stage::GivingUp(_), Act::GiveUp(edge)) => edged(edge),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Arming => 7,
            Stage::AskingPool => 6,
            Stage::Opening { .. } => 5,
            Stage::Judging => 4,
            Stage::Recording => 3,
            Stage::Writing { .. } => 2,
            Stage::Founding { .. } => 1,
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

/// Bears a database. `prepares` says that a later attach publishes it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<E, I>, Told<E, I, H, F>, End<H, F>, BearRun<H, F>>(out, ()),
        out == if prepares { ask::<E, I, H, F>(Act::Arm, Stage::Arming) }
            else { ask::<E, I, H, F>(Act::Open, Stage::Opening { prepares }) },
))]
pub fn begin<E, I, H, F>(prepares: bool) -> Turn<E, I, H, F> {
    if prepares {
        Next::Ask(Act::Arm, BearRun { stage: Stage::Arming })
    } else {
        Next::Ask(Act::Open, BearRun { stage: Stage::Opening { prepares } })
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, F> BearRun<H, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<E, I>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<E, I>, Told<E, I, H, F>, End<H, F>, BearRun<H, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Arming, Told::Armed) => out == ask::<E, I, H, F>(Act::AskPool, Stage::AskingPool),
                (Stage::AskingPool, Told::PoolOpen) =>
                    out == ask::<E, I, H, F>(Act::Open, Stage::Opening { prepares: true }),
                (Stage::Opening { prepares }, Told::Opened(edge)) => if prepares {
                    out == ask::<E, I, H, F>(Act::Judge(edge), Stage::Judging)
                } else {
                    out == ask::<E, I, H, F>(Act::Write(edge), Stage::Writing { prepares })
                },
                (Stage::Judging, Told::Admitted(edge)) => out == ask::<E, I, H, F>(Act::Record(edge), Stage::Recording),
                (Stage::Recording, Told::Recorded(edge)) =>
                    out == ask::<E, I, H, F>(Act::Write(edge), Stage::Writing { prepares: true }),
                (Stage::Writing { prepares }, Told::Written(edge, image)) =>
                    out == ask::<E, I, H, F>(Act::Found(edge, image), Stage::Founding { prepares }),
                (Stage::Founding { .. }, Told::Founded(edge, head)) =>
                    out == ask::<E, I, H, F>(Act::Settle(edge), Stage::Settling(head)),
                (Stage::Judging | Stage::Recording | Stage::Writing { .. } | Stage::Founding { .. }, Told::Refused { edge, why }) =>
                    out == ask::<E, I, H, F>(Act::GiveUp(edge), Stage::GivingUp(why)),
                (Stage::Settling(head), Told::Settled) => out == ends::<E, I, H, F>(Ok(head)),
                (Stage::GivingUp(why), Told::GivenUp) => out == ends::<E, I, H, F>(Err(Unborn::Failed(why))),
                (_, Told::Failed(why)) => out == ends::<E, I, H, F>(Err(Unborn::Failed(why))),
                _ => out == ends::<E, I, H, F>(Err(Unborn::Odd)),
            },
    ))]
    pub fn on<E, I>(self, told: Told<E, I, H, F>) -> Turn<E, I, H, F> {
        match (self.stage, told) {
            (Stage::Arming, Told::Armed) => Next::Ask(Act::AskPool, BearRun { stage: Stage::AskingPool }),
            (Stage::AskingPool, Told::PoolOpen) => Next::Ask(Act::Open, BearRun { stage: Stage::Opening { prepares: true } }),
            (Stage::Opening { prepares: true }, Told::Opened(edge)) =>
                Next::Ask(Act::Judge(edge), BearRun { stage: Stage::Judging }),
            (Stage::Opening { prepares: false }, Told::Opened(edge)) =>
                Next::Ask(Act::Write(edge), BearRun { stage: Stage::Writing { prepares: false } }),
            (Stage::Judging, Told::Admitted(edge)) => Next::Ask(Act::Record(edge), BearRun { stage: Stage::Recording }),
            (Stage::Recording, Told::Recorded(edge)) =>
                Next::Ask(Act::Write(edge), BearRun { stage: Stage::Writing { prepares: true } }),
            (Stage::Writing { prepares }, Told::Written(edge, image)) =>
                Next::Ask(Act::Found(edge, image), BearRun { stage: Stage::Founding { prepares } }),
            (Stage::Founding { .. }, Told::Founded(edge, head)) =>
                Next::Ask(Act::Settle(edge), BearRun { stage: Stage::Settling(head) }),
            (Stage::Judging | Stage::Recording | Stage::Writing { .. } | Stage::Founding { .. }, Told::Refused { edge, why }) =>
                Next::Ask(Act::GiveUp(edge), BearRun { stage: Stage::GivingUp(why) }),
            (Stage::Settling(head), Told::Settled) => Next::Done(Ok(head)),
            (Stage::GivingUp(why), Told::GivenUp) => Next::Done(Err(Unborn::Failed(why))),
            // The edge stays open until its timer, which reads what became of the birth.
            (_, Told::Failed(why)) => Next::Done(Err(Unborn::Failed(why))),
            (_, _) => Next::Done(Err(Unborn::Odd)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E, I, H, F> Plan<Act<E, I>, Told<E, I, H, F>, End<H, F>> for BearRun<H, F> {
    fn step(self, answer: Told<E, I, H, F>) -> Turn<E, I, H, F> {
        self.on(answer)
    }
}
