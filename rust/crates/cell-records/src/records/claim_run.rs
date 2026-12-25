//! How a birth takes its id, against an import from a lost region, without its I/O.
//!
//! An import reserves the route of its id and then looks for a birth record. A birth writes its record and then looks at the
//! route. So whichever comes second sees the other, and at most one of them writes anything in storage. Both can give way:
//! each caller hears that the id is taken, and goes on under another one. The record of the birth ends with its timer, and the
//! import gives up the route that it reserved.
//!
//! Whoever fences an id for good takes it in the same way first, with the record of the birth that does not come.
//!
//! A birth takes nothing back. Another attempt of it may stand on the same record, which only its timer or the import that
//! holds the id removes. The look before the write spares most losers a record. `verification/verus/id_claim` proves both sides
//! together, over every order of their steps.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of a birth that takes its id. `T` names one write of the record.
pub enum Act<T> {
    /// Read whether an import holds the route.
    Look,
    /// Create the record, or find one there.
    Write,
    /// Read again whether an import holds the route.
    Route,
    /// Read whether the record is still the one of this write.
    Record(T),
}

/// What came of an act.
pub enum Told<T, F> {
    /// Whether an import holds the route.
    Held(bool),
    Wrote(T),
    /// A record stood there already.
    Stood,
    Kept { tag: T, stands: bool },
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum End<T> {
    /// This call wrote the record, and the id belongs to the birth.
    Recorded(T),
    /// A record stood, and no import held the route afterwards. The caller reads whose record it is before it goes on.
    Stands,
}

pub enum Unfinished<F> {
    /// An import holds the id.
    Held,
    /// The record was replaced or removed meanwhile.
    Moved,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

pub enum Stage<T> {
    Looking,
    Writing,
    /// The record stands. `wrote` is absent where another call wrote it.
    Routing { wrote: Option<T> },
    Reading,
}

pub struct ClaimRun<T> {
    pub stage: Stage<T>,
}

pub type Turn<T, F> = Next<Act<T>, ClaimRun<T>, Result<End<T>, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the id. They have no definition, so whatever is proved holds for every history.

/// `tag` names the record that this call wrote.
pub uninterp spec fn wrote<T>(tag: T) -> bool;
/// A birth record stood under the id.
pub uninterp spec fn stood() -> bool;
/// No import held the route at a time when the record stood already.
pub uninterp spec fn unheld() -> bool;
/// The record that this call wrote still stood after [`unheld`].
pub uninterp spec fn kept<T>(tag: T) -> bool;

pub open spec fn answered<T, F>(act: Act<T>, told: Told<T, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Look, Told::Held(_)) => true,
        (Act::Write, Told::Wrote(tag)) => wrote(tag),
        (Act::Write, Told::Stood) => stood(),
        (Act::Route, Told::Held(held)) => !held ==> unheld(),
        (Act::Record(before), Told::Kept { tag, stands }) => tag == before && (stands ==> kept(tag)),
        _ => false,
    }
}

pub open spec fn next<T, F>(act: Act<T>, stage: Stage<T>) -> Turn<T, F> { Next::Ask(act, ClaimRun { stage }) }

pub open spec fn ends<T, F>(end: Result<End<T>, Unfinished<F>>) -> Turn<T, F> { Next::Done(end) }

impl<T> ClaimRun<T> {
    pub open spec fn follows<F>(self, told: Told<T, F>) -> Turn<T, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Looking, Told::Held(held)) => if held { ends(Err(Unfinished::Held)) } else { next(Act::Write, Stage::Writing) },
            (Stage::Writing, Told::Wrote(tag)) => next(Act::Route, Stage::Routing { wrote: Some(tag) }),
            (Stage::Writing, Told::Stood) => next(Act::Route, Stage::Routing { wrote: None }),
            (Stage::Routing { wrote }, Told::Held(held)) => if held {
                ends(Err(Unfinished::Held))
            } else {
                match wrote {
                    Some(tag) => next(Act::Record(tag), Stage::Reading),
                    None => ends(Ok(End::Stands)),
                }
            },
            (Stage::Reading, Told::Kept { tag, stands }) =>
                if stands { ends(Ok(End::Recorded(tag))) } else { ends(Err(Unfinished::Moved)) },
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act<T>) -> bool {
        match (self.stage, act) {
            (Stage::Looking, Act::Look) | (Stage::Writing, Act::Write) => true,
            (Stage::Routing { wrote: Some(tag) }, Act::Route) => wrote(tag),
            (Stage::Routing { wrote: None }, Act::Route) => stood(),
            (Stage::Reading, Act::Record(tag)) => wrote(tag) && unheld(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking => 4,
            Stage::Writing => 3,
            Stage::Routing { .. } => 2,
            Stage::Reading => 1,
        })
    }
}

impl<T, F> Law<Act<T>, Told<T, F>, Result<End<T>, Unfinished<F>>> for ClaimRun<T> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<T>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<T>, answer: Told<T, F>) -> bool { answered(request, answer) }

    /// A birth goes on only over a record that no import can have missed.
    open spec fn meets(goal: (), end: Result<End<T>, Unfinished<F>>) -> bool {
        match end {
            Ok(End::Recorded(tag)) => wrote(tag) && unheld() && kept(tag),
            Ok(End::Stands) => stood() && unheld(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the claim of one birth.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<T>, Told<T, F>, Result<End<T>, Unfinished<F>>, ClaimRun<T>>(out, ()),
        out == next::<T, F>(Act::Look, Stage::Looking),
))]
pub fn begin<T, F>() -> Turn<T, F> {
    Next::Ask(Act::Look, ClaimRun { stage: Stage::Looking })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<T> ClaimRun<T> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<T>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<T>, Told<T, F>, Result<End<T>, Unfinished<F>>, ClaimRun<T>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<F>(self, told: Told<T, F>) -> Turn<T, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Looking | Stage::Routing { .. }, Told::Held(true)) => Next::Done(Err(Unfinished::Held)),
            (Stage::Looking, Told::Held(false)) => Next::Ask(Act::Write, ClaimRun { stage: Stage::Writing }),
            (Stage::Writing, Told::Wrote(tag)) =>
                Next::Ask(Act::Route, ClaimRun { stage: Stage::Routing { wrote: Some(tag) } }),
            (Stage::Writing, Told::Stood) => Next::Ask(Act::Route, ClaimRun { stage: Stage::Routing { wrote: None } }),
            // An import that published its database holds the route no more, and its own record stands then.
            (Stage::Routing { wrote: Some(tag) }, Told::Held(false)) =>
                Next::Ask(Act::Record(tag), ClaimRun { stage: Stage::Reading }),
            (Stage::Routing { wrote: None }, Told::Held(false)) => Next::Done(Ok(End::Stands)),
            (Stage::Reading, Told::Kept { tag, stands: true }) => Next::Done(Ok(End::Recorded(tag))),
            (Stage::Reading, Told::Kept { stands: false, .. }) => Next::Done(Err(Unfinished::Moved)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<T, F> Plan<Act<T>, Told<T, F>, Result<End<T>, Unfinished<F>>> for ClaimRun<T> {
    fn step(self, answer: Told<T, F>) -> Turn<T, F> {
        self.on(answer)
    }
}
