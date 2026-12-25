//! Which older segments a covered segment leaves behind, without the reads.
//!
//! Only its successor names a segment, so the newest is destroyed last. The walk goes from segment to segment down to the
//! start of the log, or to a destroyed one that nobody describes any more, below which the drop journal has to answer.
//! It says "nothing older is left" only if each key that it met is destroyed. Every segment that it met is written down as
//! owed, or stays with the caller as part of a tail without a gap.
//! `verification/verus/older_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// Segments are counted down from the one that the walk begins at, which is number 0.
pub enum Ask {
    /// Read which segment this one continues, and ask the key home and the keepers what is left of it.
    Below { above: u64 },
    /// Give the segment to the caller's tail, right below the one before.
    Keep { at: u64 },
    /// Write the segment's drop down as owed, and settle it if its key is gone for good.
    Owe { at: u64 },
    /// Say whether the journal settled every segment through this one, without a gap.
    Tiled { at: u64 },
}

/// What is left of the segment below.
#[derive(Clone, Copy)]
pub enum Found {
    /// The segment above continues none of this database.
    Beginning,
    /// Its key is destroyed. `described` says whether the keepers still tell what came before it.
    Gone { described: bool },
    /// It is described, and its key is not known to be destroyed. `readable` says that the key lives and that the segment
    /// above continues it directly, with no root between.
    Stands { readable: bool },
    /// Neither is certain, and nobody describes it.
    Unclear,
}

pub enum Told<E> {
    Done,
    Found(Found),
    Tiled(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// More segments than can be counted.
    Endless,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Below,
    Keep,
    Owe { found: Found },
    Tiled,
}

/// The walk, waiting for one answer about the segment `at`, or about the one below it.
pub struct OlderRun {
    at: u64,
    /// A segment that was met is not destroyed for certain.
    left: bool,
    /// Every segment that was met is in the caller's tail.
    joined: bool,
    stage: Stage,
}

/// Whether an older segment is left.
type End<E> = Result<bool, Refusal<E>>;
type Step<E> = Next<Ask, OlderRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the segments. They have no definition, so whatever is proved holds for every history.

/// Segment `at` continues no segment of this database.
pub uninterp spec fn begins(at: u64) -> bool;
/// The key of segment `at` is destroyed.
pub uninterp spec fn gone(at: u64) -> bool;
/// The drop of segment `at` is written down, or settled.
pub uninterp spec fn owed(at: u64) -> bool;
/// The caller's tail has segment `at`, right below the one before.
pub uninterp spec fn kept(at: u64) -> bool;
/// The journal settled every segment through `at`.
pub uninterp spec fn tiled(at: u64) -> bool;

pub open spec fn all_gone(through: int) -> bool { forall|i: u64| 1 <= i <= through ==> #[trigger] gone(i) }

pub open spec fn all_kept(through: int) -> bool { forall|i: u64| 1 <= i <= through ==> #[trigger] kept(i) }

/// Each segment that was met is written down or in the caller's tail, so nobody has to find it again.
pub open spec fn held(at: u64) -> bool { owed(at) || kept(at) }

pub open spec fn all_held(through: int) -> bool { forall|i: u64| 1 <= i <= through ==> #[trigger] held(i) }

/// The walk may end at segment `at` with the answer `left`.
pub open spec fn ends(at: u64, left: bool) -> bool {
    all_held(at as int) && (left || (all_gone(at as int) && (begins(at) || tiled(at))))
}

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Below { above }, Told::Found(found)) => match found {
            Found::Beginning => begins(above),
            Found::Gone { .. } => above < u64::MAX ==> gone((above + 1) as u64),
            _ => true,
        },
        (Ask::Keep { at }, Told::Done) => kept(at),
        (Ask::Owe { at }, Told::Done) => owed(at),
        (Ask::Tiled { at }, Told::Tiled(yes)) => yes ==> tiled(at),
        _ => false,
    }
}

impl OlderRun {
    pub closed spec fn sound(self) -> bool {
        let met = if self.stage is Below || self.stage is Tiled { self.at as int } else { self.at - 1 };
        &&& !(self.stage is Below) ==> self.at >= 1
        &&& !self.left ==> all_gone(met)
        &&& self.joined ==> all_kept(met)
        &&& all_held(met)
        &&& match self.stage {
            Stage::Keep => self.left && self.joined,
            Stage::Owe { found } => !self.joined && match found {
                Found::Gone { .. } => gone(self.at),
                _ => self.left,
            },
            _ => true,
        }
    }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        self.sound() && match (self.stage, ask) {
            (Stage::Below, Ask::Below { above }) => above == self.at,
            (Stage::Keep, Ask::Keep { at }) => at == self.at,
            (Stage::Owe { .. }, Ask::Owe { at }) => at == self.at,
            (Stage::Tiled, Ask::Tiled { at }) => at == self.at,
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        ((u64::MAX - self.at) as nat, match self.stage {
            Stage::Below => 1,
            Stage::Tiled => 0,
            Stage::Keep => 2,
            Stage::Owe { .. } => 2,
        })
    }

    /// A segment comes into the caller's tail only right below all the others that were met.
    pub proof fn a_tail_has_no_gap(self, at: u64)
        requires self.asks(Ask::Keep { at }),
        ensures at >= 1, all_kept(at - 1),
    {
    }
}

pub open spec fn true_of<E>(end: End<E>) -> bool {
    match end {
        Ok(left) => exists|at: u64| #[trigger] ends(at, left),
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

proof fn ends_is_true<E>(at: u64, left: bool)
    requires ends(at, left),
    ensures true_of::<E>(Ok(left)),
{
    let end: End<E> = Ok(left);
    assert(end is Ok && end->Ok_0 == left);
    assert(ends(at, end->Ok_0));
}

impl<E> Law<Ask, Told<E>, End<E>> for OlderRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(_goal: (), end: End<E>) -> bool { true_of(end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

} // verus!

/// The walk below one segment. `tail` says that the caller has a tail that ends right below it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, OlderRun>(out, ()),
))]
pub fn begin<E>(tail: bool) -> Step<E> {
    Next::Ask(Ask::Below { above: 0 }, OlderRun { at: 0, left: false, joined: tail, stage: Stage::Below })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for OlderRun {
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
    fn step(self, answer: Told<E>) -> Step<E> {
        let OlderRun { at, left, joined, stage } = self;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if ends(at, left) { ends_is_true::<E>(at, left); }
            if ends(at, true) { ends_is_true::<E>(at, true); }
        }
        match (stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Below, Told::Found(Found::Beginning)) => Next::Done(Ok(left)),
            (Stage::Below, Told::Found(found)) => {
                if at == u64::MAX { return Next::Done(Err(Refusal::Endless)); }
                let at = at + 1;
                match found {
                    Found::Gone { .. } =>
                        Next::Ask(Ask::Owe { at }, OlderRun { at, left, joined: false, stage: Stage::Owe { found } }),
                    Found::Stands { readable: true } if joined =>
                        Next::Ask(Ask::Keep { at }, OlderRun { at, left: true, joined, stage: Stage::Keep }),
                    _ => Next::Ask(Ask::Owe { at }, OlderRun { at, left: true, joined: false, stage: Stage::Owe { found } }),
                }
            }
            (Stage::Keep, Told::Done) =>
                Next::Ask(Ask::Below { above: at }, OlderRun { at, left, joined, stage: Stage::Below }),
            (Stage::Owe { found }, Told::Done) => match found {
                Found::Gone { described: false } =>
                    Next::Ask(Ask::Tiled { at }, OlderRun { at, left, joined, stage: Stage::Tiled }),
                Found::Gone { described: true } | Found::Stands { .. } =>
                    Next::Ask(Ask::Below { above: at }, OlderRun { at, left, joined, stage: Stage::Below }),
                Found::Unclear | Found::Beginning => Next::Done(Ok(left)),
            },
            (Stage::Tiled, Told::Tiled(tiled)) => Next::Done(Ok(left || !tiled)),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
