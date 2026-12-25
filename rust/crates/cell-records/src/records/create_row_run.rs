//! How a row that nobody replaces is created, without its I/O. A lifecycle receipt and a record that is bound once run it.
//!
//! The create itself decides between two callers: it stands only where the key was absent. A caller hears that its row stands
//! only after the create that wrote it, or a reading that shows exactly that write. A create without an answer is never told
//! as another caller's row nor as nothing: whoever is told so begins the same order a second time.
//! `verification/verus/create_row_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `W` is a create of exactly one write.
pub enum Act<W> {
    /// Create the row where its key is absent.
    Create,
    /// Read the row that was in the way.
    Read,
    /// Read what became of a create without an answer.
    Settle(W),
}

/// What came of an act. `T` is the place of the row that this caller wrote, `R` a row as it was read, and `F` says why an
/// act failed.
pub enum Told<W, T, R, F> {
    /// The write of this caller stands, or stood.
    Created(T),
    /// The key was not absent.
    Occupied,
    Found(R),
    /// Nothing is stored under the key.
    Missing,
    /// The create has no answer.
    Unknown(W),
    /// Nothing shows whether the create landed.
    Unsettled,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// A row was in the way, and then it was gone.
    Vanished,
    /// Nobody knows whether the row of this caller stands.
    Unsettled,
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

/// Whose row stands.
pub enum Created<T, R> {
    Mine(T),
    /// The row that was there before. The caller judges whether it says the same.
    Theirs(R),
}

pub enum Stage {
    Creating,
    Reading,
    Settling,
}

/// The creation of one row, waiting for the answer to one act.
pub struct CreateRowRun {
    pub stage: Stage,
}

pub type End<T, R, F> = Result<Created<T, R>, Unfinished<F>>;
pub type Turn<W, T, R, F> = Next<Act<W>, CreateRowRun, End<T, R, F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the key at hand. They have no definition, so whatever is proved holds for every history.

/// The write of this caller was stored at `place`.
pub uninterp spec fn mine<T>(place: T) -> bool;
/// `row` was stored by another write.
pub uninterp spec fn theirs<R>(row: R) -> bool;
/// The create of this caller did nothing and never will.
pub uninterp spec fn refused() -> bool;
/// `write` is the create that has no answer.
pub uninterp spec fn sent<W>(write: W) -> bool;

pub open spec fn answered<W, T, R, F>(act: Act<W>, told: Told<W, T, R, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Create, Told::Created(place)) => mine(place),
        (Act::Create, Told::Occupied) => refused(),
        (Act::Create, Told::Unknown(write)) => sent(write),
        (Act::Read, Told::Found(row)) => refused() ==> theirs(row),
        (Act::Read, Told::Missing) => true,
        (Act::Settle(_), Told::Created(place)) => mine(place),
        (Act::Settle(_), Told::Found(row)) => refused() && theirs(row),
        (Act::Settle(_), Told::Unsettled) => true,
        _ => false,
    }
}

pub open spec fn asked<W, T, R, F>(act: Act<W>, stage: Stage) -> Turn<W, T, R, F> { Next::Ask(act, CreateRowRun { stage }) }

pub open spec fn ended<W, T, R, F>(end: End<T, R, F>) -> Turn<W, T, R, F> { Next::Done(end) }

impl CreateRowRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<W>(self, act: Act<W>) -> bool {
        match (self.stage, act) {
            (Stage::Creating, Act::Create) => true,
            (Stage::Reading, Act::Read) => refused(),
            (Stage::Settling, Act::Settle(write)) => sent(write),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) { (0, if self.stage is Creating { 1 } else { 0 }) }
}

impl<W, T, R, F> Law<Act<W>, Told<W, T, R, F>, End<T, R, F>> for CreateRowRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<W>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<W>, answer: Told<W, T, R, F>) -> bool { answered(request, answer) }

    /// A row is told as another caller's only when the create of this one can't land any more.
    open spec fn meets(goal: (), end: End<T, R, F>) -> bool {
        match end {
            Ok(Created::Mine(place)) => mine(place),
            Ok(Created::Theirs(row)) => refused() && theirs(row),
            Err(Unfinished::Vanished) => refused(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<W>, Told<W, T, R, F>, End<T, R, F>, CreateRowRun>(out, ()),
        out == asked::<W, T, R, F>(Act::Create, Stage::Creating),
))]
pub fn begin<W, T, R, F>() -> Turn<W, T, R, F> {
    Next::Ask(Act::Create, CreateRowRun { stage: Stage::Creating })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl CreateRowRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<W>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<W>, Told<W, T, R, F>, End<T, R, F>, CreateRowRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Creating | Stage::Settling, Told::Created(place)) =>
                    out == ended::<W, T, R, F>(Ok(Created::Mine(place))),
                (Stage::Creating, Told::Occupied) => out == asked::<W, T, R, F>(Act::Read, Stage::Reading),
                (Stage::Creating, Told::Unknown(write)) => out == asked::<W, T, R, F>(Act::Settle(write), Stage::Settling),
                (Stage::Reading | Stage::Settling, Told::Found(row)) =>
                    out == ended::<W, T, R, F>(Ok(Created::Theirs(row))),
                (Stage::Reading, Told::Missing) => out == ended::<W, T, R, F>(Err(Unfinished::Vanished)),
                (Stage::Settling, Told::Unsettled) => out == ended::<W, T, R, F>(Err(Unfinished::Unsettled)),
                (_, Told::Failed(why)) => out == ended::<W, T, R, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<W, T, R, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<W, T, R, F>(self, told: Told<W, T, R, F>) -> Turn<W, T, R, F> {
        match (self.stage, told) {
            (Stage::Creating, Told::Created(place)) => Next::Done(Ok(Created::Mine(place))),
            (Stage::Settling, Told::Created(place)) => Next::Done(Ok(Created::Mine(place))),
            (Stage::Creating, Told::Occupied) => Next::Ask(Act::Read, CreateRowRun { stage: Stage::Reading }),
            (Stage::Creating, Told::Unknown(write)) =>
                Next::Ask(Act::Settle(write), CreateRowRun { stage: Stage::Settling }),
            (Stage::Reading, Told::Found(row)) => Next::Done(Ok(Created::Theirs(row))),
            (Stage::Settling, Told::Found(row)) => Next::Done(Ok(Created::Theirs(row))),
            (Stage::Reading, Told::Missing) => Next::Done(Err(Unfinished::Vanished)),
            (Stage::Settling, Told::Unsettled) => Next::Done(Err(Unfinished::Unsettled)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<W, T, R, F> Plan<Act<W>, Told<W, T, R, F>, End<T, R, F>> for CreateRowRun {
    fn step(self, answer: Told<W, T, R, F>) -> Turn<W, T, R, F> {
        self.on(answer)
    }
}
