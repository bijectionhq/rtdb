//! When the log segment under a parked head may go before a restore, without the calls.
//!
//! The root of the parked head answers for everything that the segment holds. The segment goes last of its line: while an
//! older one stands, only this one leads to it. Whatever is not settled now is written down as owed, so somebody finishes it
//! although this restore is refused.
//! `verification/verus/parked_drop_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub enum Ask {
    /// Ask the key home and the keepers what is left of the segment.
    Probe,
    /// Write the segment's drop down as owed, and settle it if its key is gone for good.
    Owe,
    /// Walk the older segments, writing each one down that is left. Say whether one is.
    Older,
    /// Say whether the journal still owes the drop of an older segment.
    Outstanding,
    /// Say whether the journal settled every segment through this one, without a gap.
    Tiled,
    /// Require that the root register names the root of the parked head, registering a pending one.
    Register,
    /// Destroy the segment.
    Drop,
}

/// What is left of a segment.
#[derive(Clone, Copy)]
pub enum Found {
    /// The parked head stands on no segment of this database.
    None,
    /// The key is destroyed. `described` says whether the keepers still tell what came before the segment.
    Gone { described: bool },
    /// The key lives, and the keepers describe the segment.
    Live,
    /// Neither is certain.
    Unclear { described: bool },
}

pub enum Told<E> {
    Done,
    Found(Found),
    Yes(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// An older segment is left, or the journal has a gap. What is left is written down.
    Retained,
    /// Nobody can say what is left of the segment. Its drop is written down.
    Unclear,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Probe,
    // The key is gone.
    OweGone { described: bool },
    OlderGone,
    Tiled { older: bool },
    // The segment lives.
    OlderLive,
    Outstanding,
    OweLive,
    Register,
    Drop,
    // Nobody can say.
    OlderUnclear,
    OweUnclear,
}

/// The way of one parked segment, waiting for one answer.
pub struct ParkedDropRun {
    stage: Stage,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, ParkedDropRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the segment. They have no definition, so whatever is proved holds for every history.

pub uninterp spec fn found(what: Found) -> bool;
/// The drop of the segment is written down, or settled.
pub uninterp spec fn owed() -> bool;
/// The walk found no older segment that is left.
pub uninterp spec fn older_gone() -> bool;
/// The journal owes no drop of an older segment.
pub uninterp spec fn none_outstanding() -> bool;
/// The journal settled every segment through this one.
pub uninterp spec fn tiled() -> bool;
/// The register names the root of the parked head as published.
pub uninterp spec fn registered() -> bool;
/// The segment is destroyed.
pub uninterp spec fn dropped() -> bool;

pub open spec fn gone() -> bool { exists|described: bool| #[trigger] found(Found::Gone { described }) }

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Probe, Told::Found(what)) => found(what),
        (Ask::Owe, Told::Done) => owed(),
        (Ask::Older, Told::Yes(left)) => !left ==> older_gone(),
        (Ask::Outstanding, Told::Yes(left)) => !left ==> none_outstanding(),
        (Ask::Tiled, Told::Yes(yes)) => yes ==> tiled(),
        (Ask::Register, Told::Done) => registered(),
        (Ask::Drop, Told::Done) => dropped(),
        _ => false,
    }
}

impl ParkedDropRun {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Probe, Ask::Probe) => true,
            (Stage::OweGone { described }, Ask::Owe) => found(Found::Gone { described }),
            (Stage::OlderGone, Ask::Older) => gone() && owed(),
            (Stage::Tiled { older }, Ask::Tiled) =>
                gone() && owed() && (older || older_gone() || found(Found::Gone { described: false })),
            (Stage::OlderLive, Ask::Older) => found(Found::Live),
            (Stage::Outstanding, Ask::Outstanding) => found(Found::Live) && older_gone(),
            (Stage::OweLive, Ask::Owe) => found(Found::Live),
            (Stage::Register, Ask::Register) => found(Found::Live) && older_gone() && none_outstanding(),
            (Stage::Drop, Ask::Drop) => found(Found::Live) && older_gone() && none_outstanding() && registered(),
            (Stage::OlderUnclear, Ask::Older) => true,
            (Stage::OweUnclear, Ask::Owe) => true,
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Probe => 5,
            Stage::OweGone { .. } => 4,
            Stage::OlderGone => 3,
            Stage::Tiled { .. } => 2,
            Stage::OlderLive => 4,
            Stage::Outstanding => 3,
            Stage::Register => 2,
            Stage::Drop => 1,
            Stage::OweLive => 0,
            Stage::OlderUnclear => 1,
            Stage::OweUnclear => 0,
        }
    }

    /// A segment is destroyed only alive, last of its line, and under a root that the register names.
    pub proof fn nothing_older_is_cut_off(self)
        requires self.asks(Ask::Drop),
        ensures found(Found::Live), older_gone(), none_outstanding(), registered(),
    {
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(_) => found(Found::None) || (gone() && owed() && tiled()) || dropped(),
        Err(Refusal::Retained) | Err(Refusal::Unclear) => owed(),
        Err(Refusal::Failed(_)) => true,
        Err(Refusal::Stray) => false,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for ParkedDropRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(_goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, ParkedDropRun>(out, ()),
))]
pub fn begin<E>() -> Step<E> { Next::Ask(Ask::Probe, ParkedDropRun { stage: Stage::Probe }) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for ParkedDropRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Probe, Told::Found(what)) => match what {
                Found::None => Next::Done(Ok(())),
                Found::Gone { described } => Next::Ask(Ask::Owe, ParkedDropRun { stage: Stage::OweGone { described } }),
                Found::Live => Next::Ask(Ask::Older, ParkedDropRun { stage: Stage::OlderLive }),
                Found::Unclear { described: true } => Next::Ask(Ask::Older, ParkedDropRun { stage: Stage::OlderUnclear }),
                Found::Unclear { described: false } => Next::Ask(Ask::Owe, ParkedDropRun { stage: Stage::OweUnclear }),
            },
            (Stage::OweGone { described: true }, Told::Done) => Next::Ask(Ask::Older, ParkedDropRun { stage: Stage::OlderGone }),
            (Stage::OweGone { described: false }, Told::Done) =>
                Next::Ask(Ask::Tiled, ParkedDropRun { stage: Stage::Tiled { older: false } }),
            (Stage::OlderGone, Told::Yes(older)) => Next::Ask(Ask::Tiled, ParkedDropRun { stage: Stage::Tiled { older } }),
            (Stage::Tiled { older }, Told::Yes(tiled)) => if tiled && !older {
                Next::Done(Ok(()))
            } else {
                Next::Done(Err(Refusal::Retained))
            },
            (Stage::OlderLive, Told::Yes(false)) => Next::Ask(Ask::Outstanding, ParkedDropRun { stage: Stage::Outstanding }),
            (Stage::Outstanding, Told::Yes(false)) => Next::Ask(Ask::Register, ParkedDropRun { stage: Stage::Register }),
            (Stage::OlderLive, Told::Yes(true)) | (Stage::Outstanding, Told::Yes(true)) =>
                Next::Ask(Ask::Owe, ParkedDropRun { stage: Stage::OweLive }),
            (Stage::OweLive, Told::Done) => Next::Done(Err(Refusal::Retained)),
            (Stage::Register, Told::Done) => Next::Ask(Ask::Drop, ParkedDropRun { stage: Stage::Drop }),
            (Stage::Drop, Told::Done) => Next::Done(Ok(())),
            (Stage::OlderUnclear, Told::Yes(_)) => Next::Ask(Ask::Owe, ParkedDropRun { stage: Stage::OweUnclear }),
            (Stage::OweUnclear, Told::Done) => Next::Done(Err(Refusal::Unclear)),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
