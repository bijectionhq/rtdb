//! One round of deletes of pages and roots that no head named when they were listed, without its I/O.
//!
//! The log's head decides. A publication that was staged at or below the head of the listing can still name a listed page, until
//! the head moves. So a round deletes only by what a later head names, and moves the head itself when nobody else did.
//! A page deleted sooner is one that a published row deadline needs. `verification/verus/sweep_run` mounts this file.

#![allow(unexpected_cfgs)]

use crate::head_fence::fences_publication;
use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `H` is a head as it was read, and `N` what one names.
pub enum Act<H, N> {
    Look,
    /// Move the head over the one that was read, without a change of what it names.
    Move(H),
    /// Read what the head names.
    Names(H),
    /// Delete what was listed and is not named.
    Delete(N),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, N, F> {
    /// The database takes no more commits.
    Cold,
    /// The head, and its version.
    Head(H, u64),
    Named(N),
    /// The act did nothing for now: an append is not decided, another writer moved the head, or checkpoints are unread.
    NotNow,
    Deleted,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

/// How a round ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Swept {
    /// Some of the listing was deleted.
    Deleted,
    /// The listing is of no use any more.
    Forget,
    /// Nothing was deleted, and the listing still stands.
    Later,
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage {
    Looking,
    Moving,
    Naming,
    Deleting,
}

/// A round that waits for the answer to one act.
pub struct SweepRun {
    /// The version of the head after the listing.
    pub seen: u64,
    pub stage: Stage,
}

pub type End<F> = Result<Swept, Unfinished<F>>;
pub type Turn<H, N, F> = Next<Act<H, N>, SweepRun, End<F>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the log at hand. They have no definition, so whatever is proved holds for every history.

pub uninterp spec fn version_of<H>(head: H) -> u64;
/// A head past `seen` names exactly `names`.
pub uninterp spec fn beyond<N>(names: N, seen: u64) -> bool;
/// The database takes no more commits.
pub uninterp spec fn cold() -> bool;
/// The deletes spared what a head past `seen` names.
pub uninterp spec fn spared(seen: u64) -> bool;

pub open spec fn answered<H, N, F>(act: Act<H, N>, told: Told<H, N, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Look, Told::Cold) => cold(),
        (Act::Look | Act::Move(_), Told::Head(head, at)) => at == version_of(head),
        (Act::Move(_) | Act::Names(_), Told::NotNow) => true,
        (Act::Names(head), Told::Named(names)) =>
            forall|seen: u64| seen < version_of(head) ==> #[trigger] beyond(names, seen),
        (Act::Delete(names), Told::Deleted) => forall|seen: u64| beyond(names, seen) ==> #[trigger] spared(seen),
        _ => false,
    }
}

pub open spec fn asked<H, N, F>(act: Act<H, N>, seen: u64, stage: Stage) -> Turn<H, N, F> {
    Next::Ask(act, SweepRun { seen, stage })
}

pub open spec fn ended<H, N, F>(end: End<F>) -> Turn<H, N, F> { Next::Done(end) }

impl SweepRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H, N>(self, act: Act<H, N>) -> bool {
        match (self.stage, act) {
            (Stage::Looking, Act::Look) => true,
            (Stage::Moving, Act::Move(_)) => true,
            (Stage::Naming, Act::Names(head)) => self.seen < version_of(head),
            (Stage::Deleting, Act::Delete(names)) => beyond(names, self.seen),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking => 3,
            Stage::Moving => 2,
            Stage::Naming => 1,
            Stage::Deleting => 0,
        })
    }
}

impl<H, N, F> Law<Act<H, N>, Told<H, N, F>, End<F>> for SweepRun {
    /// The version of the head after the listing.
    type Goal = u64;

    open spec fn goal(&self) -> u64 { self.seen }

    open spec fn awaits(&self, request: Act<H, N>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, N>, answer: Told<H, N, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: u64, end: End<F>) -> bool {
        match end {
            Ok(Swept::Deleted) => spared(goal),
            Ok(Swept::Forget) => cold(),
            _ => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// A round over a listing after which the head had the version `seen`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Act<H, N>, Told<H, N, F>, End<F>, SweepRun>(out, seen),
        out == asked::<H, N, F>(Act::Look, seen, Stage::Looking),
))]
pub fn begin<H, N, F>(seen: u64) -> Turn<H, N, F> {
    Next::Ask(Act::Look, SweepRun { seen, stage: Stage::Looking })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SweepRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<H, N>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H, N>, Told<H, N, F>, End<F>, SweepRun>(out, self.seen),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Looking, Told::Cold) => out == ended::<H, N, F>(Ok(Swept::Forget)),
                (Stage::Looking, Told::Head(head, at)) => if self.seen < at {
                    out == asked::<H, N, F>(Act::Names(head), self.seen, Stage::Naming)
                } else {
                    out == asked::<H, N, F>(Act::Move(head), self.seen, Stage::Moving)
                },
                (Stage::Moving, Told::Head(head, at)) => if self.seen < at {
                    out == asked::<H, N, F>(Act::Names(head), self.seen, Stage::Naming)
                } else {
                    out == ended::<H, N, F>(Ok(Swept::Later))
                },
                (Stage::Moving | Stage::Naming, Told::NotNow) => out == ended::<H, N, F>(Ok(Swept::Later)),
                (Stage::Naming, Told::Named(names)) =>
                    out == asked::<H, N, F>(Act::Delete(names), self.seen, Stage::Deleting),
                (Stage::Deleting, Told::Deleted) => out == ended::<H, N, F>(Ok(Swept::Deleted)),
                (_, Told::Failed(why)) => out == ended::<H, N, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<H, N, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<H, N, F>(self, told: Told<H, N, F>) -> Turn<H, N, F> {
        let seen = self.seen;
        match (self.stage, told) {
            (Stage::Looking, Told::Cold) => Next::Done(Ok(Swept::Forget)),
            (Stage::Looking, Told::Head(head, at)) => if fences_publication(seen, at) {
                Next::Ask(Act::Names(head), SweepRun { seen, stage: Stage::Naming })
            } else {
                Next::Ask(Act::Move(head), SweepRun { seen, stage: Stage::Moving })
            },
            (Stage::Moving, Told::Head(moved, at)) => if fences_publication(seen, at) {
                Next::Ask(Act::Names(moved), SweepRun { seen, stage: Stage::Naming })
            } else {
                Next::Done(Ok(Swept::Later))
            },
            (Stage::Moving, Told::NotNow) => Next::Done(Ok(Swept::Later)),
            (Stage::Naming, Told::NotNow) => Next::Done(Ok(Swept::Later)),
            (Stage::Naming, Told::Named(names)) => Next::Ask(Act::Delete(names), SweepRun { seen, stage: Stage::Deleting }),
            (Stage::Deleting, Told::Deleted) => Next::Done(Ok(Swept::Deleted)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H, N, F> Plan<Act<H, N>, Told<H, N, F>, End<F>> for SweepRun {
    fn step(self, answer: Told<H, N, F>) -> Turn<H, N, F> {
        self.on(answer)
    }
}
