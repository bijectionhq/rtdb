//! The discard of a reserved fork that nobody attached, without its I/O. The turn of the fork is held over all of it.
//!
//! The discard writes its claim into the disposition first, over a birth record that names exactly its fork. Only then does it
//! fence the id or end what was born under it, and it records that end before it answers. A retry of the same order finds its
//! claim or its record and goes on from there. `verification/verus/discard_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of a discard. `P` is its claim as the register holds it, `H` the head of the fork as it was read, and `F` the end of
/// the fork that the discard records.
pub enum Act<P, H, F> {
    Look,
    /// Ask whether the id was fenced or its database ended.
    AskSpent,
    /// Write a birth record that names the fork, or check the one that stands.
    Name,
    /// Write the claim where no disposition stands.
    Claim,
    /// Fence the id if nothing was born under it.
    Retire(P),
    /// Check that what was born is the fork, and read its head.
    See(P),
    /// Drop the fork over the head that was read.
    Drop(P, H),
    /// Check that this discard ended the fork whose head has an End.
    Judge(P, H),
    /// Arm the disposal of the fenced id. Without a claim the end is recorded already.
    Arm(Option<P>, F),
    /// Write the end over the claim.
    Record(P, F),
    Tidy(F),
}

/// The disposition that stands.
pub enum Found<P, F> {
    Free,
    /// This discard claimed the fork.
    Mine(P),
    /// This discard finished. `fenced` says that the fork was never born.
    Finished { end: F, fenced: bool },
    /// An attach has the fork.
    Attached,
    /// The fork expired, or it ended after its attach.
    EndsItself,
    /// Another discard has the fork.
    Another,
}

/// What came of an act. `E` says why it failed.
pub enum Told<P, H, F, E> {
    Found(Found<P, F>),
    Spent(bool),
    Named,
    Claimed(P),
    /// Another write of the disposition came first.
    Moved,
    Fenced(P, F),
    /// Something was born under the id.
    Occupied(P),
    Lives(P, H),
    HasEnd(P, H),
    Ended(P, F),
    Armed(Option<P>, F),
    Recorded(F),
    Tidied(F),
    /// The birth record, the head or its End is not of this fork and this order.
    Another,
    Failed(E),
}

/// Why the fork was not discarded.
pub enum Undone<E> {
    /// The id is over for every fork. Its evidence says which fork it was.
    Spent,
    /// The fork expired or ended, and that is not finished.
    EndsItself,
    Attached,
    Another,
    Moved,
    /// The answer belongs to another act.
    Unsettled,
    Failed(E),
}

pub enum Stage<P, F> {
    Looking,
    Asking { ends_itself: bool },
    /// The birth record is checked before the disposition that was found decides.
    Naming(Found<P, F>),
    Claiming,
    Retiring,
    Seeing,
    /// The drop, or the check of the End that stands.
    Ending,
    Arming,
    Recording,
    Tidying,
}

/// A discard that waits for the answer to one act.
pub struct DiscardRun<P, F> {
    pub stage: Stage<P, F>,
}

pub type Turn<P, H, F, E> = Next<Act<P, H, F>, DiscardRun<P, F>, Result<F, Undone<E>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the fork. They have no definition, so whatever is proved holds for every history.

/// The birth record of the id names exactly this fork and its reservation.
pub uninterp spec fn named() -> bool;
/// The register held no disposition, and the id was not spent, when they were read.
pub uninterp spec fn free() -> bool;
/// The register holds this claim of this discard. Only its own end follows it.
pub uninterp spec fn claimed<P>(claim: P) -> bool;
/// The fork that the order names was born, and this head of it was read after the claim.
pub uninterp spec fn read<H>(head: H) -> bool;
/// The head that was read has no End.
pub uninterp spec fn lives<H>(head: H) -> bool;
/// `end` is how this discard ended the fork: by a fence of its id, or by a drop.
pub uninterp spec fn ended_by_it<F>(end: F) -> bool;
/// The register holds `end` as that of this discard.
pub uninterp spec fn recorded<F>(end: F) -> bool;

/// What the found disposition says.
pub open spec fn found_true<P, F>(found: Found<P, F>) -> bool {
    match found {
        Found::Mine(claim) => claimed(claim),
        Found::Finished { end, .. } => ended_by_it(end) && recorded(end),
        _ => true,
    }
}

pub open spec fn answered<P, H, F, E>(act: Act<P, H, F>, told: Told<P, H, F, E>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Look, Told::Found(found)) => found_true(found),
        (Act::AskSpent, Told::Spent(spent)) => !spent ==> free(),
        (Act::Name, Told::Named) => named(),
        (Act::Name, Told::Another) => true,
        (Act::Claim, Told::Claimed(claim)) => claimed(claim),
        (Act::Claim, Told::Moved) => true,
        (Act::Retire(_), Told::Fenced(claim, end)) => claimed(claim) && ended_by_it(end),
        (Act::Retire(_), Told::Occupied(claim)) => claimed(claim),
        (Act::See(_), Told::Lives(claim, head)) => claimed(claim) && read(head) && lives(head),
        (Act::See(_), Told::HasEnd(claim, head)) => claimed(claim) && read(head),
        (Act::See(_), Told::Another) => true,
        (Act::Drop(..), Told::Ended(claim, end)) | (Act::Judge(..), Told::Ended(claim, end)) => claimed(claim) && ended_by_it(end),
        (Act::Drop(..), Told::Another) | (Act::Judge(..), Told::Another) => true,
        (Act::Arm(claim, end), Told::Armed(back, same)) => same == end && back == claim,
        (Act::Record(_, end), Told::Recorded(same)) => same == end && recorded(end),
        (Act::Record(..), Told::Moved) => true,
        (Act::Tidy(end), Told::Tidied(same)) => same == end,
        _ => false,
    }
}

impl<P, F> DiscardRun<P, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H>(self, act: Act<P, H, F>) -> bool {
        match (self.stage, act) {
            (Stage::Looking, Act::Look) => true,
            (Stage::Asking { .. }, Act::AskSpent) => true,
            (Stage::Naming(found), Act::Name) => found_true(found) && (found is Free ==> free()) && !(found is EndsItself),
            (Stage::Claiming, Act::Claim) => named() && free(),
            (Stage::Retiring, Act::Retire(claim)) => named() && claimed(claim),
            (Stage::Seeing, Act::See(claim)) => named() && claimed(claim),
            (Stage::Ending, Act::Drop(claim, head)) => named() && claimed(claim) && read(head) && lives(head),
            (Stage::Ending, Act::Judge(claim, head)) => named() && claimed(claim) && read(head),
            (Stage::Arming, Act::Arm(claim, end)) => ended_by_it(end) && match claim {
                Some(claim) => claimed(claim),
                None => recorded(end),
            },
            (Stage::Recording, Act::Record(claim, end)) => claimed(claim) && ended_by_it(end),
            (Stage::Tidying, Act::Tidy(end)) => ended_by_it(end) && recorded(end),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        match self.stage {
            Stage::Looking => (9, 0),
            Stage::Asking { .. } => (8, 0),
            Stage::Naming(_) => (7, 0),
            Stage::Claiming => (6, 0),
            Stage::Retiring => (5, 0),
            Stage::Seeing => (4, 0),
            Stage::Ending => (3, 0),
            Stage::Arming => (2, 0),
            Stage::Recording => (1, 0),
            Stage::Tidying => (0, 0),
        }
    }
}

impl<P, H, F, E> Law<Act<P, H, F>, Told<P, H, F, E>, Result<F, Undone<E>>> for DiscardRun<P, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<P, H, F>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<P, H, F>, answer: Told<P, H, F, E>) -> bool { answered(request, answer) }

    /// The caller hears only of an end that this discard made and that is recorded.
    open spec fn meets(goal: (), end: Result<F, Undone<E>>) -> bool {
        end matches Ok(end) ==> ended_by_it(end) && recorded(end)
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Act<P, H, F>, Told<P, H, F, E>, Result<F, Undone<E>>, DiscardRun<P, F>>(out, ()),
))]
pub fn begin<P, H, F, E>() -> Turn<P, H, F, E> {
    Next::Ask(Act::Look, DiscardRun { stage: Stage::Looking })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, F> DiscardRun<P, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<P, H, F>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<P, H, F>, Told<P, H, F, E>, Result<F, Undone<E>>, DiscardRun<P, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            self.stage matches Stage::Naming(found) && found is Attached && told is Named
                ==> out == Next::<Act<P, H, F>, DiscardRun<P, F>, Result<F, Undone<E>>>::Done(Err(Undone::Attached)),
            self.stage matches Stage::Asking { ends_itself } && ends_itself && told is Spent ==> out is Done,
            self.stage is Ending ==> (told matches Told::Ended(claim, end) ==>
                (out matches Next::Ask(act, _) && act == Act::<P, H, F>::Record(claim, end))),
            told matches Told::Failed(why)
                ==> out == Next::<Act<P, H, F>, DiscardRun<P, F>, Result<F, Undone<E>>>::Done(Err(Undone::Failed(why))),
    ))]
    pub fn on<H, E>(self, told: Told<P, H, F, E>) -> Turn<P, H, F, E> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Undone::Failed(why))),
            (Stage::Looking, Told::Found(found)) => match found {
                Found::Free => Next::Ask(Act::AskSpent, DiscardRun { stage: Stage::Asking { ends_itself: false } }),
                Found::EndsItself => Next::Ask(Act::AskSpent, DiscardRun { stage: Stage::Asking { ends_itself: true } }),
                other => Next::Ask(Act::Name, DiscardRun { stage: Stage::Naming(other) }),
            },
            (Stage::Asking { ends_itself }, Told::Spent(spent)) => {
                if spent { return Next::Done(Err(Undone::Spent)); }
                if ends_itself { return Next::Done(Err(Undone::EndsItself)); }
                Next::Ask(Act::Name, DiscardRun { stage: Stage::Naming(Found::Free) })
            }
            (Stage::Naming(found), Told::Named) => match found {
                Found::Free => Next::Ask(Act::Claim, DiscardRun { stage: Stage::Claiming }),
                Found::Mine(claim) => Next::Ask(Act::Retire(claim), DiscardRun { stage: Stage::Retiring }),
                Found::Finished { end, fenced: true } => Next::Ask(Act::Arm(None, end), DiscardRun { stage: Stage::Arming }),
                Found::Finished { end, fenced: false } => Next::Ask(Act::Tidy(end), DiscardRun { stage: Stage::Tidying }),
                Found::Attached => Next::Done(Err(Undone::Attached)),
                Found::EndsItself => Next::Done(Err(Undone::EndsItself)),
                Found::Another => Next::Done(Err(Undone::Another)),
            },
            (Stage::Claiming, Told::Claimed(claim)) => Next::Ask(Act::Retire(claim), DiscardRun { stage: Stage::Retiring }),
            (Stage::Retiring, Told::Fenced(claim, end)) => Next::Ask(Act::Arm(Some(claim), end), DiscardRun { stage: Stage::Arming }),
            (Stage::Retiring, Told::Occupied(claim)) => Next::Ask(Act::See(claim), DiscardRun { stage: Stage::Seeing }),
            (Stage::Seeing, Told::Lives(claim, head)) => Next::Ask(Act::Drop(claim, head), DiscardRun { stage: Stage::Ending }),
            (Stage::Seeing, Told::HasEnd(claim, head)) => Next::Ask(Act::Judge(claim, head), DiscardRun { stage: Stage::Ending }),
            (Stage::Ending, Told::Ended(claim, end)) => Next::Ask(Act::Record(claim, end), DiscardRun { stage: Stage::Recording }),
            (Stage::Arming, Told::Armed(Some(claim), end)) => Next::Ask(Act::Record(claim, end), DiscardRun { stage: Stage::Recording }),
            (Stage::Arming, Told::Armed(None, end)) => Next::Ask(Act::Tidy(end), DiscardRun { stage: Stage::Tidying }),
            (Stage::Recording, Told::Recorded(end)) => Next::Ask(Act::Tidy(end), DiscardRun { stage: Stage::Tidying }),
            (Stage::Tidying, Told::Tidied(end)) => Next::Done(Ok(end)),
            (Stage::Naming(_) | Stage::Seeing | Stage::Ending, Told::Another) => Next::Done(Err(Undone::Another)),
            (Stage::Claiming | Stage::Recording, Told::Moved) => Next::Done(Err(Undone::Moved)),
            _ => Next::Done(Err(Undone::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, H, F, E> Plan<Act<P, H, F>, Told<P, H, F, E>, Result<F, Undone<E>>> for DiscardRun<P, F> {
    fn step(self, answer: Told<P, H, F, E>) -> Turn<P, H, F, E> {
        self.on(answer)
    }
}
