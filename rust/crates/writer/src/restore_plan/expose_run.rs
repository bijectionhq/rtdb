//! In which order a parked head of a restore becomes the one that everybody reads, without the calls.
//!
//! The object of the head's root is stored first, then the register that keeps its files names it, and only then the mark
//! goes. So a reader never opens a head whose root a collection may still take away. Whoever stops in between leaves the
//! mark, and the next one does all three again. `verification/verus/expose_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_run_plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_run_plan::contract::leads, vstd::prelude::*};

pub enum Ask {
    /// Store the object of the head's root.
    Object,
    /// Name that root in the register that keeps its files.
    Register,
    /// Take the mark from the head, so that every reader sees it.
    Show,
}

pub enum Told<E> {
    Done,
    /// The act failed, or nobody answered.
    Failed(E),
}

pub enum Refusal<E> {
    /// The mark can still stand, and whoever finds it finishes the restore.
    Failed(E),
    /// The receipt is of another head or of another writer.
    Foreign,
}

enum Stage {
    Object,
    Register,
    Show,
}

/// The way of one parked head to its readers, waiting for one answer.
pub struct ExposeRun {
    /// The log's heads have a scope, so a mark hides this one. Without it the parked head is shown already.
    scoped: bool,
    stage: Stage,
}

/// What the receipt says of the head, and what the head is.
#[derive(Clone, Copy)]
pub struct Named {
    pub receipt_epoch: u64,
    pub epoch: u64,
    pub receipt_at: u64,
    pub at: u64,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, ExposeRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the head. They have no definition, so whatever is proved holds for every history.

/// The object of the head's root is stored.
pub uninterp spec fn stored() -> bool;
/// The register names the root, so its files stay.
pub uninterp spec fn registered() -> bool;
/// Every reader sees the head.
pub uninterp spec fn shown() -> bool;

impl Named {
    pub open spec fn agree(self) -> bool { self.receipt_epoch == self.epoch && self.receipt_at == self.at }
}

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    told is Done ==> match ask {
        Ask::Object => stored(),
        Ask::Register => registered(),
        Ask::Show => shown(),
    }
}

impl ExposeRun {
    pub closed spec fn hides(self) -> bool { self.scoped }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Object, Ask::Object) => true,
            (Stage::Register, Ask::Register) => stored(),
            (Stage::Show, Ask::Show) => self.scoped && stored() && registered(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat { match self.stage { Stage::Object => 2, Stage::Register => 1, Stage::Show => 0 } }

    /// The mark goes only from a head whose root is stored and registered.
    pub proof fn shows_only_a_registered_head(self)
        requires self.asks(Ask::Show),
        ensures stored(), registered(),
    {
    }
}

pub open spec fn true_of<E>(hidden: bool, end: End<E>) -> bool {
    end is Ok ==> stored() && registered() && (hidden ==> shown())
}

impl<E> Law<Ask, Told<E>, End<E>> for ExposeRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.hides() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(hidden: bool, end: End<E>) -> bool { true_of(hidden, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Ask, Told<E>, End<E>, ExposeRun>(out, scoped),
        out is Ask <==> named.agree(),
))]
pub fn begin<E>(named: Named, scoped: bool) -> Step<E> {
    if named.receipt_epoch != named.epoch || named.receipt_at != named.at { return Next::Done(Err(Refusal::Foreign)); }
    Next::Ask(Ask::Object, ExposeRun { scoped, stage: Stage::Object })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for ExposeRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for ExposeRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, ExposeRun, End<E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let scoped = self.scoped;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Object, Told::Done) => Next::Ask(Ask::Register, ExposeRun { scoped, stage: Stage::Register }),
            (Stage::Register, Told::Done) => {
                if !scoped { return Next::Done(Ok(())); }
                Next::Ask(Ask::Show, ExposeRun { scoped, stage: Stage::Show })
            }
            (Stage::Show, Told::Done) => Next::Done(Ok(())),
        }
    }
}
