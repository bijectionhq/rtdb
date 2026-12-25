//! The order in which a committed erase is told to its database's descendants, without its reads and writes.
//!
//! The entry comes first, then the dues that follow it, then the settlement of the subtree under a publication of the
//! family's fence, then the masking mark. The publication goes only once the mark reached the erase. Each act finds what an
//! earlier run left, so a new run starts at the entry again. `verification/verus/owed_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// What the run asks for. `F` is the publication that stands in the family's fence.
pub enum Ask<F> {
    /// Write the entry of the erase at `at`, or find it.
    Enter { at: u64 },
    /// Arm what has to run after the erase.
    Arm { at: u64 },
    /// Add the publication or take up the standing one, and settle every stream of the subtree under it.
    Settle { at: u64 },
    /// Check that the head still names the tenure that this publisher saw.
    Stand,
    /// Publish the keys of the entry, raise the masking mark and read it.
    Mark { at: u64 },
    /// Remove the publication.
    Close(F),
}

pub enum Told<F, E> {
    /// The answer to [`Ask::Enter`], [`Ask::Arm`], [`Ask::Stand`] and [`Ask::Close`].
    Done,
    Settled(F),
    /// The mark that was read.
    Marked(u64),
    /// The step failed, or nothing says that it was done.
    Failed(E),
}

/// Why the erase isn't told. The next run finishes it.
pub enum Refusal<E> {
    /// Before a publication was asked for.
    Unpublished(E),
    /// A publication of this erase may stand.
    Publishing(E),
    /// The mark is below the erase, so the publication stays.
    Behind,
    /// An answer belongs to another step.
    Stray,
}

enum Stage<F> {
    Entering,
    Arming,
    Settling,
    Standing(F),
    Marking(F),
    Closing { mark: u64 },
}

/// The publication of the erase at `at`, waiting for one answer. A publisher without a seat is `watched`: the database may
/// have left the tenure that it saw.
pub struct OwedRun<F> {
    at: u64,
    watched: bool,
    stage: Stage<F>,
}

type Step<F, E> = Next<Ask<F>, OwedRun<F>, Result<u64, Refusal<E>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub ghost struct Goal {
    pub at: u64,
    pub watched: bool,
}

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The ledger holds the entry of the erase at `at`.
pub uninterp spec fn entered(at: u64) -> bool;
/// What runs after the erase at `at` is armed.
pub uninterp spec fn armed(at: u64) -> bool;
/// Every stream of the subtree settled under a standing publication of the erase at `at`.
pub uninterp spec fn settled(at: u64) -> bool;
/// The publication is one of the erase at `at`.
pub uninterp spec fn publishes<F>(publication: F, at: u64) -> bool;
/// The head named the watched tenure after the subtree had settled.
pub uninterp spec fn stood() -> bool;
/// The masking mark was read at `mark`. It only rises.
pub uninterp spec fn marked(mark: u64) -> bool;
/// No publication of the erase at `at` stands.
pub uninterp spec fn released(at: u64) -> bool;

/// A descendant that reads the mark from now on finds the entry, and no stream still decides without it.
pub open spec fn may_mark(goal: Goal) -> bool {
    entered(goal.at) && armed(goal.at) && settled(goal.at) && (goal.watched ==> stood())
}

pub open spec fn answered<F, E>(ask: Ask<F>, told: Told<F, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Enter { at }, Told::Done) => entered(at),
        (Ask::Arm { at }, Told::Done) => armed(at),
        (Ask::Settle { at }, Told::Settled(publication)) => settled(at) && publishes(publication, at),
        (Ask::Stand, Told::Done) => stood(),
        (Ask::Mark { .. }, Told::Marked(mark)) => marked(mark),
        (Ask::Close(publication), Told::Done) => forall|at: u64| #[trigger] publishes(publication, at) ==> released(at),
        _ => false,
    }
}

impl<F> OwedRun<F> {
    pub closed spec fn aim(self) -> Goal { Goal { at: self.at, watched: self.watched } }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask<F>) -> bool {
        let goal = self.aim();
        match (self.stage, ask) {
            (Stage::Entering, Ask::Enter { at }) => at == goal.at,
            (Stage::Arming, Ask::Arm { at }) => at == goal.at && entered(at),
            (Stage::Settling, Ask::Settle { at }) => at == goal.at && entered(at) && armed(at),
            (Stage::Standing(publication), Ask::Stand) =>
                entered(goal.at) && armed(goal.at) && settled(goal.at) && publishes(publication, goal.at),
            (Stage::Marking(publication), Ask::Mark { at }) => at == goal.at && may_mark(goal) && publishes(publication, at),
            (Stage::Closing { mark }, Ask::Close(publication)) =>
                goal.at <= mark && marked(mark) && publishes(publication, goal.at),
            _ => false,
        }
    }

    spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Entering => 5,
            Stage::Arming => 4,
            Stage::Settling => 3,
            Stage::Standing(_) => 2,
            Stage::Marking(_) => 1,
            Stage::Closing { .. } => 0,
        })
    }
}

impl<F, E> Law<Ask<F>, Told<F, E>, Result<u64, Refusal<E>>> for OwedRun<F> {
    type Goal = Goal;

    closed spec fn goal(&self) -> Goal { self.aim() }

    open spec fn awaits(&self, request: Ask<F>) -> bool { self.asks(request) }

    open spec fn answers(request: Ask<F>, answer: Told<F, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: Goal, end: Result<u64, Refusal<E>>) -> bool {
        match end {
            Ok(mark) => goal.at <= mark && marked(mark) && released(goal.at),
            Err(refusal) => !(refusal is Stray),
        }
    }

    closed spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// The mark is asked for only with everything done that it announces.
pub proof fn the_mark_comes_last<F>(run: OwedRun<F>, at: u64)
    requires run.asks(Ask::Mark { at }),
    ensures at == run.aim().at, may_mark(run.aim()),
{
}

/// A publication goes only once the mark reached its erase.
pub proof fn a_publication_stands_until_the_mark<F>(run: OwedRun<F>, publication: F)
    requires run.asks(Ask::Close(publication)),
    ensures exists|mark: u64| run.aim().at <= mark && #[trigger] marked(mark),
{
}

}

/// Starts with the entry, whatever an earlier run left behind.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask<F>, Told<F, E>, Result<u64, Refusal<E>>, OwedRun<F>>(out, Goal { at, watched }),
))]
pub fn begin<F, E>(at: u64, watched: bool) -> Step<F, E> {
    Next::Ask(Ask::Enter { at }, OwedRun { at, watched, stage: Stage::Entering })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<F, E> Plan<Ask<F>, Told<F, E>, Result<u64, Refusal<E>>> for OwedRun<F> {
    fn step(self, answer: Told<F, E>) -> Step<F, E> {
        let OwedRun { at, watched, stage } = self;
        match (stage, answer) {
            (Stage::Entering, Told::Done) => Next::Ask(Ask::Arm { at }, OwedRun { at, watched, stage: Stage::Arming }),
            (Stage::Arming, Told::Done) => Next::Ask(Ask::Settle { at }, OwedRun { at, watched, stage: Stage::Settling }),
            (Stage::Entering | Stage::Arming, Told::Failed(why)) => Next::Done(Err(Refusal::Unpublished(why))),
            (Stage::Settling, Told::Settled(publication)) => if watched {
                Next::Ask(Ask::Stand, OwedRun { at, watched, stage: Stage::Standing(publication) })
            } else {
                Next::Ask(Ask::Mark { at }, OwedRun { at, watched, stage: Stage::Marking(publication) })
            },
            (Stage::Standing(publication), Told::Done) =>
                Next::Ask(Ask::Mark { at }, OwedRun { at, watched, stage: Stage::Marking(publication) }),
            (Stage::Marking(publication), Told::Marked(mark)) => if mark < at {
                Next::Done(Err(Refusal::Behind))
            } else {
                Next::Ask(Ask::Close(publication), OwedRun { at, watched, stage: Stage::Closing { mark } })
            },
            (Stage::Closing { mark }, Told::Done) => Next::Done(Ok(mark)),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Publishing(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
