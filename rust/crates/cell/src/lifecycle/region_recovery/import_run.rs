//! The acts by which one source of a lost region is bound to its one replacement, without their I/O.
//!
//! The record of the source decides which replacement continues it, and only an operator frees it from one that can never be born
//! (`release_run`). So the id of the replacement is looked at first. Its claim names the source, its route is reserved, and only then is it looked at again and
//! vouched for. An id that is used is given back, and the source stays free for another one. The claim decides between two
//! attempts with the same id: one that is vouched for is not given back unless the source went to another replacement.
//! `verification/verus/import_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// Why an import binds nothing.
#[derive(Clone, Copy)]
pub enum Why {
    /// A database has the id of the replacement, or had it.
    Used,
    /// The source or the replacement belongs to another import.
    Elsewhere,
}

/// One act of an import. `K` is the claim of the replacement as it was read, `W` the source's record and `H` the birth.
pub enum Act<K, W, H> {
    /// Read the source's record.
    Look,
    /// Read whether a database has or had the id of the replacement, before anything is written.
    Check,
    /// Claim the replacement for the source.
    Take,
    /// Reserve the replacement's route.
    Reserve(K),
    /// Read once more whether the id is free. From the reservation on, every other birth under it is refused.
    Vet(K),
    /// Record in the claim that the id is free for this import.
    Vouch(K),
    /// Record in the claim that the replacement is given back. For a used id that ends only a claim that nobody vouched for.
    GiveBack(Why),
    /// Give the reserved route up.
    Release,
    /// Create the source's record, which names the replacement.
    Bind,
    /// Have the recovery node bear the replacement.
    Bear(W),
    /// Read the source's record after a birth that failed.
    Again,
    /// Sign the birth and settle the source's record with it.
    Settle { bound: W, born: H },
}

/// What the source's record says.
pub enum Found<W, P> {
    Nothing,
    /// It names this import, which has no receipt yet.
    Bound(W),
    Installed(P),
    /// It names another replacement, or was freed from this one.
    Elsewhere,
    /// It names this replacement under another fence or cut.
    Otherwise,
}

pub enum Given {
    /// The replacement holds no claim for this source.
    Nothing,
    Back,
    /// Somebody vouched for the used id, so it stays claimed.
    Vouched,
}

/// What came of an act. `P` is the receipt of the import.
pub enum Told<K, W, H, P, F> {
    Found(Found<W, P>),
    /// Whether the id is free.
    Free(bool),
    /// The claim names this source.
    Taken(K),
    /// The replacement was given back by an earlier attempt.
    TakenBack,
    /// The claim names another source.
    OtherSource,
    Reserved(K),
    Vetted { claim: K, free: bool },
    Vouched,
    Given(Given),
    Released,
    Born { bound: W, born: H },
    Settled(P),
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The source is not bound by this call.
    Refused(Why),
    /// Another attempt vouched for the id, so the use that this one saw may be the birth of this very import.
    Overtaken,
    /// `wrote`: something may be written.
    Failed { why: F, wrote: bool },
    /// The answer belongs to another act.
    Unsettled,
}

pub enum Stage<F> {
    Looking,
    Checking,
    Taking,
    Reserving,
    Vetting,
    Vouching,
    Giving(Why),
    Releasing(Why),
    Binding,
    Bearing,
    /// The birth failed with this.
    Doubting(F),
    Settling,
}

/// An import that waits for the answer to one act.
pub struct ImportRun<F> {
    pub stage: Stage<F>,
}

pub type Turn<K, W, H, P, F> = Next<Act<K, W, H>, ImportRun<F>, Result<P, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the two databases. They have no definition, so whatever is proved holds for every history.

/// `claim` names this source.
pub uninterp spec fn claimed<K>(claim: K) -> bool;
/// The route of the replacement is reserved, and from then on every other birth under its id is refused.
pub uninterp spec fn reserved<K>(claim: K) -> bool;
/// No database had the id once the route was reserved.
pub uninterp spec fn free<K>(claim: K) -> bool;
/// The claim was vouched for. Only an attempt that finds the source at another replacement gives it back then.
pub uninterp spec fn vouched() -> bool;
/// The source's record names another replacement.
pub uninterp spec fn lost() -> bool;
/// The claim says that the replacement is given back. No attempt binds the source to it any more.
pub uninterp spec fn given() -> bool;
/// The source's record names this import.
pub uninterp spec fn bound<W>(record: W) -> bool;
/// The replacement was born for this import, with this birth.
pub uninterp spec fn born<H>(birth: H) -> bool;
/// The source's record holds this receipt of this import.
pub uninterp spec fn installed<P>(receipt: P) -> bool;

pub open spec fn read<W, P>(found: Found<W, P>) -> bool {
    match found {
        Found::Bound(record) => bound(record),
        Found::Installed(receipt) => installed(receipt),
        Found::Elsewhere => lost(),
        Found::Nothing | Found::Otherwise => true,
    }
}

pub open spec fn answered<K, W, H, P, F>(act: Act<K, W, H>, told: Told<K, W, H, P, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Look | Act::Bind | Act::Again, Told::Found(found)) => read(found),
        (Act::Check, Told::Free(_)) => true,
        (Act::Take, Told::Taken(claim)) => claimed(claim),
        (Act::Take, Told::TakenBack) => given(),
        (Act::Take, Told::OtherSource) => true,
        (Act::Reserve(before), Told::Reserved(claim)) => claim == before && reserved(claim),
        (Act::Vet(before), Told::Vetted { claim, free: clear }) => claim == before && (clear ==> free(claim)),
        (Act::Vouch(_), Told::Vouched) => vouched(),
        (Act::Vouch(_), Told::TakenBack) => given(),
        (Act::GiveBack(_), Told::Given(how)) => how is Back ==> given(),
        (Act::Release, Told::Released) => true,
        (Act::Bear(before), Told::Born { bound: record, born: birth }) => record == before && born(birth),
        (Act::Settle { .. }, Told::Settled(receipt)) => installed(receipt),
        _ => false,
    }
}

pub open spec fn next<K, W, H, P, F>(act: Act<K, W, H>, stage: Stage<F>) -> Turn<K, W, H, P, F> {
    Next::Ask(act, ImportRun { stage })
}

pub open spec fn ends<K, W, H, P, F>(end: Result<P, Unfinished<F>>) -> Turn<K, W, H, P, F> { Next::Done(end) }

impl<F> Stage<F> {
    /// Nothing was asked yet that writes.
    pub open spec fn unwritten(self) -> bool { self is Looking || self is Checking }
}

impl<F> ImportRun<F> {
    pub open spec fn follows<K, W, H, P>(self, told: Told<K, W, H, P, F>) -> Turn<K, W, H, P, F> {
        match (self.stage, told) {
            (Stage::Bearing, Told::Failed(why)) => next(Act::Again, Stage::Doubting(why)),
            (stage, Told::Failed(why)) => ends(Err(Unfinished::Failed { why, wrote: !stage.unwritten() })),
            (Stage::Looking | Stage::Binding, Told::Found(found)) => match found {
                Found::Bound(record) => next(Act::Bear(record), Stage::Bearing),
                Found::Installed(receipt) => ends(Ok(receipt)),
                Found::Elsewhere => next(Act::GiveBack(Why::Elsewhere), Stage::Giving(Why::Elsewhere)),
                Found::Otherwise => ends(Err(Unfinished::Refused(Why::Elsewhere))),
                Found::Nothing => if self.stage is Looking {
                    next(Act::Check, Stage::Checking)
                } else {
                    ends(Err(Unfinished::Unsettled))
                },
            },
            (Stage::Checking, Told::Free(clear)) => if clear {
                next(Act::Take, Stage::Taking)
            } else {
                next(Act::GiveBack(Why::Used), Stage::Giving(Why::Used))
            },
            (Stage::Taking, Told::Taken(claim)) => next(Act::Reserve(claim), Stage::Reserving),
            (Stage::Taking | Stage::Vouching, Told::TakenBack) => next(Act::Release, Stage::Releasing(Why::Used)),
            (Stage::Taking, Told::OtherSource) => ends(Err(Unfinished::Refused(Why::Elsewhere))),
            (Stage::Reserving, Told::Reserved(claim)) => next(Act::Vet(claim), Stage::Vetting),
            (Stage::Vetting, Told::Vetted { claim, free: clear }) => if clear {
                next(Act::Vouch(claim), Stage::Vouching)
            } else {
                next(Act::GiveBack(Why::Used), Stage::Giving(Why::Used))
            },
            (Stage::Vouching, Told::Vouched) => next(Act::Bind, Stage::Binding),
            (Stage::Giving(why), Told::Given(how)) => if how is Back {
                next(Act::Release, Stage::Releasing(why))
            } else if how is Vouched {
                ends(Err(Unfinished::Overtaken))
            } else {
                ends(Err(Unfinished::Refused(why)))
            },
            (Stage::Releasing(why), Told::Released) => ends(Err(Unfinished::Refused(why))),
            (Stage::Bearing, Told::Born { bound: record, born: birth }) =>
                next(Act::Settle { bound: record, born: birth }, Stage::Settling),
            (Stage::Doubting(why), Told::Found(found)) => match found {
                Found::Installed(receipt) => ends(Ok(receipt)),
                _ => ends(Err(Unfinished::Failed { why, wrote: true })),
            },
            (Stage::Settling, Told::Settled(receipt)) => ends(Ok(receipt)),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<K, W, H>(self, act: Act<K, W, H>) -> bool {
        match (self.stage, act) {
            (Stage::Looking, Act::Look) | (Stage::Checking, Act::Check) | (Stage::Taking, Act::Take) => true,
            (Stage::Reserving, Act::Reserve(claim)) => claimed(claim),
            (Stage::Vetting, Act::Vet(claim)) => claimed(claim) && reserved(claim),
            (Stage::Vouching, Act::Vouch(claim)) => claimed(claim) && reserved(claim) && free(claim),
            (Stage::Giving(why), Act::GiveBack(asked)) => asked == why && (why is Elsewhere ==> lost()),
            (Stage::Releasing(_), Act::Release) => given(),
            (Stage::Binding, Act::Bind) => vouched(),
            (Stage::Bearing, Act::Bear(record)) => bound(record),
            (Stage::Doubting(_), Act::Again) => true,
            (Stage::Settling, Act::Settle { bound: record, born: birth }) => bound(record) && born(birth),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking => 11,
            Stage::Checking => 10,
            Stage::Taking => 9,
            Stage::Reserving => 8,
            Stage::Vetting => 7,
            Stage::Vouching => 6,
            Stage::Binding => 5,
            Stage::Giving(_) => 4,
            Stage::Releasing(_) => 3,
            Stage::Bearing => 3,
            Stage::Doubting(_) => 2,
            Stage::Settling => 2,
        })
    }
}

impl<K, W, H, P, F> Law<Act<K, W, H>, Told<K, W, H, P, F>, Result<P, Unfinished<F>>> for ImportRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<K, W, H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<K, W, H>, answer: Told<K, W, H, P, F>) -> bool { answered(request, answer) }

    /// A caller hears of an import only once the source's record holds its receipt.
    open spec fn meets(goal: (), end: Result<P, Unfinished<F>>) -> bool {
        end matches Ok(receipt) ==> installed(receipt)
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the import of one source.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<K, W, H>, Told<K, W, H, P, F>, Result<P, Unfinished<F>>, ImportRun<F>>(out, ()),
        out == next::<K, W, H, P, F>(Act::Look, Stage::Looking),
))]
pub fn begin<K, W, H, P, F>() -> Turn<K, W, H, P, F> {
    Next::Ask(Act::Look, ImportRun { stage: Stage::Looking })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out => ensures out == next::<K, W, H, P, F>(act, stage)))]
fn go<K, W, H, P, F>(act: Act<K, W, H>, stage: Stage<F>) -> Turn<K, W, H, P, F> {
    Next::Ask(act, ImportRun { stage })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<F> ImportRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<K, W, H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<K, W, H>, Told<K, W, H, P, F>, Result<P, Unfinished<F>>, ImportRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<K, W, H, P>(self, told: Told<K, W, H, P, F>) -> Turn<K, W, H, P, F> {
        match (self.stage, told) {
            // A concurrent attempt may have settled the import, so the record is read before the failure is told.
            (Stage::Bearing, Told::Failed(why)) => go(Act::Again, Stage::Doubting(why)),
            (Stage::Looking | Stage::Checking, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed { why, wrote: false })),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed { why, wrote: true })),
            (Stage::Looking | Stage::Binding, Told::Found(Found::Bound(record))) => go(Act::Bear(record), Stage::Bearing),
            (Stage::Looking | Stage::Binding | Stage::Doubting(_), Told::Found(Found::Installed(receipt))) => Next::Done(Ok(receipt)),
            // The source never comes back to this id, so what an attempt left under it is given back.
            (Stage::Looking | Stage::Binding, Told::Found(Found::Elsewhere)) =>
                go(Act::GiveBack(Why::Elsewhere), Stage::Giving(Why::Elsewhere)),
            // The import that stands has this very id. Nothing of it is touched.
            (Stage::Looking | Stage::Binding, Told::Found(Found::Otherwise)) =>
                Next::Done(Err(Unfinished::Refused(Why::Elsewhere))),
            (Stage::Looking, Told::Found(Found::Nothing)) => go(Act::Check, Stage::Checking),
            (Stage::Checking, Told::Free(clear)) => if clear {
                go(Act::Take, Stage::Taking)
            } else {
                go(Act::GiveBack(Why::Used), Stage::Giving(Why::Used))
            },
            (Stage::Taking, Told::Taken(claim)) => go(Act::Reserve(claim), Stage::Reserving),
            // The attempt that gave the id back may have stopped before it gave the route up.
            (Stage::Taking | Stage::Vouching, Told::TakenBack) => go(Act::Release, Stage::Releasing(Why::Used)),
            (Stage::Taking, Told::OtherSource) => Next::Done(Err(Unfinished::Refused(Why::Elsewhere))),
            (Stage::Reserving, Told::Reserved(claim)) => go(Act::Vet(claim), Stage::Vetting),
            (Stage::Vetting, Told::Vetted { claim, free: clear }) => if clear {
                go(Act::Vouch(claim), Stage::Vouching)
            } else {
                go(Act::GiveBack(Why::Used), Stage::Giving(Why::Used))
            },
            (Stage::Vouching, Told::Vouched) => go(Act::Bind, Stage::Binding),
            (Stage::Giving(why), Told::Given(Given::Back)) => go(Act::Release, Stage::Releasing(why)),
            (Stage::Giving(_), Told::Given(Given::Vouched)) => Next::Done(Err(Unfinished::Overtaken)),
            (Stage::Giving(why), Told::Given(Given::Nothing)) => Next::Done(Err(Unfinished::Refused(why))),
            (Stage::Releasing(why), Told::Released) => Next::Done(Err(Unfinished::Refused(why))),
            (Stage::Bearing, Told::Born { bound: record, born: birth }) =>
                go(Act::Settle { bound: record, born: birth }, Stage::Settling),
            (Stage::Doubting(why), Told::Found(_)) => Next::Done(Err(Unfinished::Failed { why, wrote: true })),
            (Stage::Settling, Told::Settled(receipt)) => Next::Done(Ok(receipt)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<K, W, H, P, F> Law<Act<K, W, H>, Told<K, W, H, P, F>, Result<P, Unfinished<F>>> for ImportRun<F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, ImportRun, Law, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<K, W, H, P, F> Law<Act<K, W, H>, Told<K, W, H, P, F>, Result<P, Unfinished<F>>> for ImportRun<F> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<K, W, H>) -> bool { false }
            open spec fn answers(_request: Act<K, W, H>, _answer: Told<K, W, H, P, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<P, Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<K, W, H, P, F> Plan<Act<K, W, H>, Told<K, W, H, P, F>, Result<P, Unfinished<F>>> for ImportRun<F> {
    fn step(self, answer: Told<K, W, H, P, F>) -> Turn<K, W, H, P, F> {
        self.on(answer)
    }
}
