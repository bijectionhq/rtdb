//! The adoption of a parked database by the destination of its Move, without its I/O.
//!
//! The destination seals the head once, right after the source's cut. The seal is sent only over a checked cut. Whatever it
//! answered, the head read back decides whether this Move stands there. What the head owes is armed only over a head that
//! stands. A repeat finds the adopted head and arms the rest. `verification/verus/adopt_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

use crate::lifecycle::succession::{Adoption, Landing, MoveStep, adoption};

/// One act of an adoption. `H` is a head as it was read.
pub enum Act<H> {
    /// Check the evidence of the cut in the head of version `cut`, and that the route still admits this Move.
    Prove { cut: u64 },
    /// Send the destination's seal over the head of version `cut`.
    Adopt { cut: u64 },
    /// Read which seal stands right after `cut`. `committed` says that the keepers answered the sent one as applied.
    Look { cut: u64, committed: bool },
    /// Arm in the destination what the adopted head owes.
    Arm(H),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, F> {
    Proved,
    /// The seal was sent. If it is not `committed`, nothing says whether it landed.
    Sent { committed: bool },
    Seen { landing: Landing, head: H },
    Armed(H),
    Failed(F),
}

pub enum Unfinished<F> {
    /// Another seal stands right after the cut, so this Move did not land and never will.
    Lost,
    /// Nothing says whether this Move landed.
    Unsettled,
    Failed(F),
}

pub enum Stage {
    Proving,
    Sending,
    Looking { committed: bool },
    Arming,
}

/// An adoption that waits for the answer to one act.
pub struct AdoptRun {
    /// The head version of the source's cut.
    pub cut: u64,
    pub stage: Stage,
}

pub type Turn<H, F> = Next<Act<H>, AdoptRun, Result<H, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The evidence of the cut was checked, and the route admitted this Move after that.
pub uninterp spec fn proved(cut: u64) -> bool;
/// `head` is the head that the seal of this Move left right after the cut.
pub uninterp spec fn adopted<H>(cut: u64, head: H) -> bool;
/// Another seal stands right after the cut.
pub uninterp spec fn passed_over(cut: u64) -> bool;
/// The destination holds the dues that `head` owes.
pub uninterp spec fn armed<H>(head: H) -> bool;

/// A seal that is not this Move's stands right after the cut.
pub open spec fn shows_another(landing: Landing) -> bool {
    match landing {
        Landing::Seal { selected, exact } => !selected && exact,
        Landing::Another => true,
        Landing::Unclear => false,
    }
}

pub open spec fn shows_this(landing: Landing) -> bool {
    match landing {
        Landing::Seal { selected, .. } => selected,
        _ => false,
    }
}

pub open spec fn answered<H, F>(act: Act<H>, told: Told<H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Prove { cut }, Told::Proved) => proved(cut),
        (Act::Adopt { .. }, Told::Sent { .. }) => true,
        (Act::Look { cut, committed }, Told::Seen { landing, head }) => {
            &&& shows_this(landing) ==> adopted(cut, head)
            &&& shows_another(landing) && !committed ==> passed_over(cut)
        },
        (Act::Arm(head), Told::Armed(back)) => back == head && armed(head),
        _ => false,
    }
}

/// Where a run goes whose Move stands in `head`.
pub open spec fn arming<H, F>(cut: u64, head: H) -> Turn<H, F> {
    Next::Ask(Act::Arm(head), AdoptRun { cut, stage: Stage::Arming })
}

pub open spec fn finished<H, F>(head: H) -> Turn<H, F> { Next::Done(Ok(head)) }

/// The caller gets the failure, and nothing says that the Move is lost.
pub open spec fn gives_up<H, F>(out: Turn<H, F>) -> bool {
    match out {
        Next::Ask(..) => false,
        Next::Done(end) => match end {
            Ok(_) => false,
            Err(why) => !(why is Lost),
        },
    }
}

/// The run ends without the Move, and calls it lost only where another seal stands and its own was not answered as applied.
pub open spec fn given_up<H, F>(committed: bool, landing: Landing, out: Turn<H, F>) -> bool {
    match out {
        Next::Ask(..) => false,
        Next::Done(end) => match end {
            Ok(_) => false,
            Err(why) => why is Lost ==> shows_another(landing) && !committed,
        },
    }
}

impl AdoptRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H>(self, act: Act<H>) -> bool {
        match (self.stage, act) {
            (Stage::Proving, Act::Prove { cut }) => cut == self.cut,
            (Stage::Sending, Act::Adopt { cut }) => cut == self.cut && proved(cut),
            (Stage::Looking { committed: held }, Act::Look { cut, committed }) => cut == self.cut && committed == held,
            (Stage::Arming, Act::Arm(head)) => adopted(self.cut, head),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Proving => 3,
            Stage::Sending => 2,
            Stage::Looking { .. } => 1,
            Stage::Arming => 0,
        })
    }
}

impl<H, F> Law<Act<H>, Told<H, F>, Result<H, Unfinished<F>>> for AdoptRun {
    /// The head version of the cut.
    type Goal = u64;

    open spec fn goal(&self) -> u64 { self.cut }

    open spec fn awaits(&self, request: Act<H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H>, answer: Told<H, F>) -> bool { answered(request, answer) }

    /// The caller publishes the route only over an adopted head whose dues are armed, and releases it only for a lost Move.
    open spec fn meets(goal: u64, end: Result<H, Unfinished<F>>) -> bool {
        match end {
            Ok(head) => adopted(goal, head) && armed(head),
            Err(why) => why is Lost ==> passed_over(goal),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Starts the adoption of the Move that was read at `step` in `head`, or goes on with one that already stands there.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        (step is Adopted ==> adopted(cut, head))
            ==> leads::<Act<H>, Told<H, F>, Result<H, Unfinished<F>>, AdoptRun>(out, cut),
        match step {
            MoveStep::Fenced => out == Next::<Act<H>, AdoptRun, Result<H, Unfinished<F>>>::Ask(
                Act::Prove { cut }, AdoptRun { cut, stage: Stage::Proving }),
            MoveStep::Adopted => out == arming::<H, F>(cut, head),
        },
))]
pub fn begin<H, F>(cut: u64, step: MoveStep, head: H) -> Turn<H, F> {
    match step {
        MoveStep::Fenced => Next::Ask(Act::Prove { cut }, AdoptRun { cut, stage: Stage::Proving }),
        MoveStep::Adopted => Next::Ask(Act::Arm(head), AdoptRun { cut, stage: Stage::Arming }),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl AdoptRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H>, Told<H, F>, Result<H, Unfinished<F>>, AdoptRun>(out, self.cut),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            told is Failed ==> gives_up(out),
            match (self.stage, told) {
                (Stage::Proving, Told::Proved) => out == Next::<Act<H>, AdoptRun, Result<H, Unfinished<F>>>::Ask(
                    Act::Adopt { cut: self.cut }, AdoptRun { cut: self.cut, stage: Stage::Sending }),
                // Whatever the seal answered, the head is read.
                (Stage::Sending, Told::Sent { committed }) => out == Next::<Act<H>, AdoptRun, Result<H, Unfinished<F>>>::Ask(
                    Act::Look { cut: self.cut, committed }, AdoptRun { cut: self.cut, stage: Stage::Looking { committed } }),
                (Stage::Looking { committed }, Told::Seen { landing, head }) =>
                    if shows_this(landing) { out == arming::<H, F>(self.cut, head) } else { given_up(committed, landing, out) },
                (Stage::Arming, Told::Armed(head)) => out == finished::<H, F>(head),
                _ => true,
            },
    ))]
    pub fn on<H, F>(self, told: Told<H, F>) -> Turn<H, F> {
        let cut = self.cut;
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Proving, Told::Proved) => Next::Ask(Act::Adopt { cut }, AdoptRun { cut, stage: Stage::Sending }),
            (Stage::Sending, Told::Sent { committed }) =>
                Next::Ask(Act::Look { cut, committed }, AdoptRun { cut, stage: Stage::Looking { committed } }),
            (Stage::Looking { committed }, Told::Seen { landing, head }) => match adoption(landing, committed) {
                Adoption::Adopted => Next::Ask(Act::Arm(head), AdoptRun { cut, stage: Stage::Arming }),
                Adoption::Lost => Next::Done(Err(Unfinished::Lost)),
                Adoption::Unsettled => Next::Done(Err(Unfinished::Unsettled)),
            },
            (Stage::Arming, Told::Armed(head)) => Next::Done(Ok(head)),
            // The answer belongs to another act.
            (_, _) => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, F> Plan<Act<H>, Told<H, F>, Result<H, Unfinished<F>>> for AdoptRun {
    fn step(self, answer: Told<H, F>) -> Turn<H, F> {
        self.on(answer)
    }
}
