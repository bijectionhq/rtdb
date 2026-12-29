//! The acts by which an operator frees a source of a lost region from a replacement that can never be born, without their I/O.
//!
//! The source's record names one replacement, and no import binds the source to another one. If the id of that replacement was
//! spent before its birth, no import of the source can end. The source is freed only then: its record names this replacement and
//! holds no receipt, the id is spent, and after that the witness gave the replacement up and names nobody for the source. What
//! cannot be read counts as standing against it. `verification/verus/release_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// Why a source is not freed.
#[derive(Clone, Copy)]
pub enum Why {
    /// No import of the source is recorded.
    Unbound,
    /// The import ended with its receipt.
    Installed,
    /// The source's record names another replacement or loss.
    Other,
    /// The replacement can still be born, or was.
    Alive,
    /// The witness names a replacement for the source that was born or can be.
    Exposed,
    /// The source's record changed since it was read.
    Moved,
}

/// One act of a release. `T` is the source's record as it was read.
pub enum Act<T> {
    /// Read the source's record.
    Look,
    /// Read whether the id of the replacement is spent.
    Slot(T),
    /// Have the witness give the replacement up, so that it never names it for the source again.
    Witness(T),
    /// Free the source, if its record still is the one that was read.
    Free(T),
    /// Give back the claim and the route of the replacement.
    Return(T),
}

/// What the source's record says.
pub enum Found<T> {
    Nothing,
    /// It names the replacement, without a receipt.
    Open(T),
    /// An earlier release freed it from this replacement.
    Freed(T),
    Installed,
    Other,
}

pub enum Told<T, F> {
    Found(Found<T>),
    Slot { record: T, spent: bool },
    Witness { record: T, names: bool },
    Freed(T),
    Moved,
    Returned,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The source stays bound as it was.
    Refused(Why),
    /// `wrote`: something may be written. A repeat goes on.
    Failed { why: F, wrote: bool },
    /// The answer belongs to another act.
    Unsettled,
}

pub enum Stage {
    Looking,
    Judging,
    Asking,
    Freeing,
    Returning,
}

/// A release that waits for the answer to one act.
pub struct ReleaseRun {
    pub stage: Stage,
}

pub type Turn<T, F> = Next<Act<T>, ReleaseRun, Result<(), Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the source. They have no definition, so whatever is proved holds for every history.

/// `record` names the replacement and holds no receipt.
pub uninterp spec fn open<T>(record: T) -> bool;
/// The id of the replacement that `record` names is spent, so no birth gets it any more.
pub uninterp spec fn spent<T>(record: T) -> bool;
/// The witness gave the replacement up after its id was spent, and names nobody for the source.
pub uninterp spec fn unexposed<T>(record: T) -> bool;
/// `record` says that the source is free of the replacement.
pub uninterp spec fn freed<T>(record: T) -> bool;
/// The claim and the route of the replacement are given back.
pub uninterp spec fn returned() -> bool;

pub open spec fn answered<T, F>(act: Act<T>, told: Told<T, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Look, Told::Found(found)) => match found {
            Found::Open(record) => open(record),
            Found::Freed(record) => freed(record),
            Found::Nothing | Found::Installed | Found::Other => true,
        },
        (Act::Slot(before), Told::Slot { record, spent: over }) => record == before && (over ==> spent(record)),
        (Act::Witness(before), Told::Witness { record, names }) => record == before && (!names ==> unexposed(record)),
        (Act::Free(_), Told::Freed(record)) => freed(record),
        (Act::Free(_), Told::Moved) => true,
        (Act::Return(_), Told::Returned) => returned(),
        _ => false,
    }
}

pub open spec fn next<T, F>(act: Act<T>, stage: Stage) -> Turn<T, F> { Next::Ask(act, ReleaseRun { stage }) }

pub open spec fn ends<T, F>(end: Result<(), Unfinished<F>>) -> Turn<T, F> { Next::Done(end) }

pub open spec fn refuses<T, F>(why: Why) -> Turn<T, F> { ends(Err(Unfinished::Refused(why))) }

impl ReleaseRun {
    pub open spec fn follows<T, F>(self, told: Told<T, F>) -> Turn<T, F> {
        match (self.stage, told) {
            (stage, Told::Failed(why)) =>
                ends(Err(Unfinished::Failed { why, wrote: stage is Freeing || stage is Returning })),
            (Stage::Looking, Told::Found(found)) => match found {
                Found::Open(record) => next(Act::Slot(record), Stage::Judging),
                Found::Freed(record) => next(Act::Return(record), Stage::Returning),
                Found::Nothing => refuses(Why::Unbound),
                Found::Installed => refuses(Why::Installed),
                Found::Other => refuses(Why::Other),
            },
            (Stage::Judging, Told::Slot { record, spent: over }) =>
                if over { next(Act::Witness(record), Stage::Asking) } else { refuses(Why::Alive) },
            (Stage::Asking, Told::Witness { record, names }) =>
                if names { refuses(Why::Exposed) } else { next(Act::Free(record), Stage::Freeing) },
            (Stage::Freeing, Told::Freed(record)) => next(Act::Return(record), Stage::Returning),
            (Stage::Freeing, Told::Moved) => refuses(Why::Moved),
            (Stage::Returning, Told::Returned) => ends(Ok(())),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<T>(self, act: Act<T>) -> bool {
        match (self.stage, act) {
            (Stage::Looking, Act::Look) => true,
            (Stage::Judging, Act::Slot(record)) => open(record),
            (Stage::Asking, Act::Witness(record)) => open(record) && spent(record),
            (Stage::Freeing, Act::Free(record)) => open(record) && spent(record) && unexposed(record),
            (Stage::Returning, Act::Return(record)) => freed(record),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking => 5,
            Stage::Judging => 4,
            Stage::Asking => 3,
            Stage::Freeing => 2,
            Stage::Returning => 1,
        })
    }
}

impl<T, F> Law<Act<T>, Told<T, F>, Result<(), Unfinished<F>>> for ReleaseRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<T>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<T>, answer: Told<T, F>) -> bool { answered(request, answer) }

    /// An operator hears that a source is free only once its replacement's claim and route are given back.
    open spec fn meets(goal: (), end: Result<(), Unfinished<F>>) -> bool { end is Ok ==> returned() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the release of one source.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<T>, Told<T, F>, Result<(), Unfinished<F>>, ReleaseRun>(out, ()),
        out == next::<T, F>(Act::Look, Stage::Looking),
))]
pub fn begin<T, F>() -> Turn<T, F> {
    Next::Ask(Act::Look, ReleaseRun { stage: Stage::Looking })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl ReleaseRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<T>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<T>, Told<T, F>, Result<(), Unfinished<F>>, ReleaseRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<T, F>(self, told: Told<T, F>) -> Turn<T, F> {
        match (self.stage, told) {
            // What could not be read is not known, so nothing is freed.
            (Stage::Freeing | Stage::Returning, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed { why, wrote: true })),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed { why, wrote: false })),
            (Stage::Looking, Told::Found(Found::Open(record))) => Next::Ask(Act::Slot(record), ReleaseRun { stage: Stage::Judging }),
            (Stage::Looking, Told::Found(Found::Nothing)) => Next::Done(Err(Unfinished::Refused(Why::Unbound))),
            (Stage::Looking, Told::Found(Found::Installed)) => Next::Done(Err(Unfinished::Refused(Why::Installed))),
            (Stage::Looking, Told::Found(Found::Other)) => Next::Done(Err(Unfinished::Refused(Why::Other))),
            // An earlier release stopped before it gave the claim and the route back.
            (Stage::Looking, Told::Found(Found::Freed(record))) =>
                Next::Ask(Act::Return(record), ReleaseRun { stage: Stage::Returning }),
            (Stage::Judging, Told::Slot { record, spent: over }) => if over {
                Next::Ask(Act::Witness(record), ReleaseRun { stage: Stage::Asking })
            } else {
                Next::Done(Err(Unfinished::Refused(Why::Alive)))
            },
            (Stage::Asking, Told::Witness { record, names }) => if names {
                Next::Done(Err(Unfinished::Refused(Why::Exposed)))
            } else {
                Next::Ask(Act::Free(record), ReleaseRun { stage: Stage::Freeing })
            },
            (Stage::Freeing, Told::Freed(record)) => Next::Ask(Act::Return(record), ReleaseRun { stage: Stage::Returning }),
            (Stage::Freeing, Told::Moved) => Next::Done(Err(Unfinished::Refused(Why::Moved))),
            (Stage::Returning, Told::Returned) => Next::Done(Ok(())),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<T, F> Law<Act<T>, Told<T, F>, Result<(), Unfinished<F>>> for ReleaseRun {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, Law, ReleaseRun, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<T, F> Law<Act<T>, Told<T, F>, Result<(), Unfinished<F>>> for ReleaseRun {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<T>) -> bool { false }
            open spec fn answers(_request: Act<T>, _answer: Told<T, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<(), Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<T, F> Plan<Act<T>, Told<T, F>, Result<(), Unfinished<F>>> for ReleaseRun {
    fn step(self, answer: Told<T, F>) -> Turn<T, F> {
        self.on(answer)
    }
}
