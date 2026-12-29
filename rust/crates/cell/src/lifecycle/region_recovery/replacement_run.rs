//! The acts by which an import bears its replacement from the source's checked image, without their I/O.
//!
//! The replacement's own files come first, then the source's open erases, then the birth root, then the head. An erase that was
//! open at the image's cut is refused where the replacement would not mask it, and recorded before anything names the
//! replacement. So a replacement that can be served has every one of them on record. A root that stands was published by the same
//! import after its erases, and a repeat goes on from it. `verification/verus/replacement_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act of a birth. `C` is the replacement's root, `H` its head.
pub enum Act<C, H> {
    /// Read the birth root that the import published.
    Look,
    /// Read whether the disposal of the replacement was admitted.
    Ask,
    /// Take back what a late attempt wrote for a replacement that is disposed.
    Withdraw,
    /// Write the replacement's own files, under every closure that the image is opened with.
    Import,
    /// Refuse an open erase that the replacement does not mask, and record the others.
    Owe(C),
    /// Publish the birth root.
    Publish(C),
    /// Read the root after a publication that failed.
    Confirm,
    /// Create the parked head on the root, or find it there.
    Head(C),
    /// Arm the replacement's deadlines.
    Arm(H),
}

pub enum Told<C, H, F> {
    /// The root that this import published.
    Root(C),
    NoRoot,
    Disposed,
    Lives,
    Withdrawn,
    Imported(C),
    Owed(C),
    Published(C),
    Headed(H),
    /// The head names another root.
    Another,
    Armed(H),
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The replacement is disposed, so it is never born.
    Disposed,
    /// Its head belongs to another birth.
    Another,
    Failed(F),
    /// The answer belongs to another act.
    Unsettled,
}

pub enum Stage<F> {
    Looking,
    Asking,
    Withdrawing,
    Importing,
    Owing,
    Publishing,
    /// Holds why the publication failed.
    Confirming(F),
    Heading,
    Arming,
}

/// A birth that waits for the answer to one act.
pub struct ReplacementRun<F> {
    pub stage: Stage<F>,
}

pub type Turn<C, H, F> = Next<Act<C, H>, ReplacementRun<F>, Result<H, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the replacement. They have no definition, so whatever is proved holds for every history.

/// Every erase that was open at the cut of the image is masked by the files of `root` and recorded.
pub uninterp spec fn owed<C>(root: C) -> bool;
/// `root` is published, and whoever published it had its open erases on record before.
pub uninterp spec fn rooted<C>(root: C) -> bool;
/// The head stands on such a root.
pub uninterp spec fn headed<H>(head: H) -> bool;
/// The deadlines of the replacement are armed.
pub uninterp spec fn armed<H>(head: H) -> bool;

pub open spec fn answered<C, H, F>(act: Act<C, H>, told: Told<C, H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Look, Told::Root(root)) => rooted(root),
        (Act::Look, Told::NoRoot) => true,
        (Act::Ask, Told::Disposed) => true,
        (Act::Ask, Told::Lives) => true,
        (Act::Withdraw, Told::Withdrawn) => true,
        (Act::Import, Told::Imported(_)) => true,
        (Act::Owe(before), Told::Owed(root)) => root == before && owed(root),
        (Act::Publish(before), Told::Published(root)) => root == before && (owed(root) ==> rooted(root)),
        (Act::Confirm, Told::Root(root)) => rooted(root),
        (Act::Confirm, Told::NoRoot) => true,
        (Act::Head(root), Told::Headed(head)) => rooted(root) ==> headed(head),
        (Act::Head(_), Told::Another) => true,
        (Act::Arm(before), Told::Armed(head)) => head == before && armed(head),
        _ => false,
    }
}

pub open spec fn next<C, H, F>(act: Act<C, H>, stage: Stage<F>) -> Turn<C, H, F> { Next::Ask(act, ReplacementRun { stage }) }

pub open spec fn ends<C, H, F>(end: Result<H, Unfinished<F>>) -> Turn<C, H, F> { Next::Done(end) }

impl<F> ReplacementRun<F> {
    pub open spec fn follows<C, H>(self, told: Told<C, H, F>) -> Turn<C, H, F> {
        match (self.stage, told) {
            (Stage::Publishing, Told::Failed(why)) => next(Act::Confirm, Stage::Confirming(why)),
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Looking, Told::Root(root)) => next(Act::Head(root), Stage::Heading),
            (Stage::Looking, Told::NoRoot) => next(Act::Ask, Stage::Asking),
            (Stage::Asking, Told::Disposed) => next(Act::Withdraw, Stage::Withdrawing),
            (Stage::Asking, Told::Lives) => next(Act::Import, Stage::Importing),
            (Stage::Withdrawing, Told::Withdrawn) => ends(Err(Unfinished::Disposed)),
            (Stage::Importing, Told::Imported(root)) => next(Act::Owe(root), Stage::Owing),
            (Stage::Owing, Told::Owed(root)) => next(Act::Publish(root), Stage::Publishing),
            (Stage::Publishing, Told::Published(root)) => next(Act::Head(root), Stage::Heading),
            (Stage::Confirming(_), Told::Root(root)) => next(Act::Head(root), Stage::Heading),
            (Stage::Confirming(why), Told::NoRoot) => ends(Err(Unfinished::Failed(why))),
            (Stage::Heading, Told::Headed(head)) => next(Act::Arm(head), Stage::Arming),
            (Stage::Heading, Told::Another) => ends(Err(Unfinished::Another)),
            (Stage::Arming, Told::Armed(head)) => ends(Ok(head)),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<C, H>(self, act: Act<C, H>) -> bool {
        match (self.stage, act) {
            (Stage::Looking, Act::Look) => true,
            (Stage::Asking, Act::Ask) => true,
            (Stage::Withdrawing, Act::Withdraw) => true,
            (Stage::Importing, Act::Import) => true,
            (Stage::Owing, Act::Owe(_)) => true,
            (Stage::Publishing, Act::Publish(root)) => owed(root),
            (Stage::Confirming(_), Act::Confirm) => true,
            (Stage::Heading, Act::Head(root)) => rooted(root),
            (Stage::Arming, Act::Arm(head)) => headed(head),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking => 8,
            Stage::Asking => 7,
            Stage::Withdrawing => 6,
            Stage::Importing => 6,
            Stage::Owing => 5,
            Stage::Publishing => 4,
            Stage::Confirming(_) => 3,
            Stage::Heading => 2,
            Stage::Arming => 1,
        })
    }
}

impl<C, H, F> Law<Act<C, H>, Told<C, H, F>, Result<H, Unfinished<F>>> for ReplacementRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<C, H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<C, H>, answer: Told<C, H, F>) -> bool { answered(request, answer) }

    /// A replacement is told as born only with a head on a root whose open erases are on record, and with its deadlines armed.
    open spec fn meets(goal: (), end: Result<H, Unfinished<F>>) -> bool { end matches Ok(head) ==> headed(head) && armed(head) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the birth of one replacement.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<C, H>, Told<C, H, F>, Result<H, Unfinished<F>>, ReplacementRun<F>>(out, ()),
        out == next::<C, H, F>(Act::Look, Stage::Looking),
))]
pub fn begin<C, H, F>() -> Turn<C, H, F> {
    Next::Ask(Act::Look, ReplacementRun { stage: Stage::Looking })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<F> ReplacementRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<C, H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<C, H>, Told<C, H, F>, Result<H, Unfinished<F>>, ReplacementRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<C, H>(self, told: Told<C, H, F>) -> Turn<C, H, F> {
        match (self.stage, told) {
            // The publication may have landed, or another attempt of this import published first.
            (Stage::Publishing, Told::Failed(why)) => Next::Ask(Act::Confirm, ReplacementRun { stage: Stage::Confirming(why) }),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Looking, Told::Root(root)) => Next::Ask(Act::Head(root), ReplacementRun { stage: Stage::Heading }),
            (Stage::Looking, Told::NoRoot) => Next::Ask(Act::Ask, ReplacementRun { stage: Stage::Asking }),
            (Stage::Asking, Told::Disposed) => Next::Ask(Act::Withdraw, ReplacementRun { stage: Stage::Withdrawing }),
            (Stage::Asking, Told::Lives) => Next::Ask(Act::Import, ReplacementRun { stage: Stage::Importing }),
            (Stage::Withdrawing, Told::Withdrawn) => Next::Done(Err(Unfinished::Disposed)),
            (Stage::Importing, Told::Imported(root)) => Next::Ask(Act::Owe(root), ReplacementRun { stage: Stage::Owing }),
            (Stage::Owing, Told::Owed(root)) => Next::Ask(Act::Publish(root), ReplacementRun { stage: Stage::Publishing }),
            (Stage::Publishing, Told::Published(root)) => Next::Ask(Act::Head(root), ReplacementRun { stage: Stage::Heading }),
            (Stage::Confirming(_), Told::Root(root)) => Next::Ask(Act::Head(root), ReplacementRun { stage: Stage::Heading }),
            (Stage::Confirming(why), Told::NoRoot) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Heading, Told::Headed(head)) => Next::Ask(Act::Arm(head), ReplacementRun { stage: Stage::Arming }),
            (Stage::Heading, Told::Another) => Next::Done(Err(Unfinished::Another)),
            (Stage::Arming, Told::Armed(head)) => Next::Done(Ok(head)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<C, H, F> Law<Act<C, H>, Told<C, H, F>, Result<H, Unfinished<F>>> for ReplacementRun<F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, Law, ReplacementRun, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<C, H, F> Law<Act<C, H>, Told<C, H, F>, Result<H, Unfinished<F>>> for ReplacementRun<F> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<C, H>) -> bool { false }
            open spec fn answers(_request: Act<C, H>, _answer: Told<C, H, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<H, Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<C, H, F> Plan<Act<C, H>, Told<C, H, F>, Result<H, Unfinished<F>>> for ReplacementRun<F> {
    fn step(self, answer: Told<C, H, F>) -> Turn<C, H, F> {
        self.on(answer)
    }
}
