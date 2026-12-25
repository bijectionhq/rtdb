//! One attempt to bind a name of the cell to a database, without its I/O.
//!
//! The name's register decides which database a name serves. It is reserved first, then the database gets its route, and then the
//! name is bound over the reservation that was read. So a name that serves always leads to a route, and the caller hears of a
//! binding only once the register holds it. `verification/verus/name_bind_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `H` is the name's register as it was read, and `R` a route.
pub enum Act<H, R> {
    /// Read the register, and see what stands in the way.
    Read,
    /// Store a reservation for the database over what was read.
    Reserve(H),
    /// Get the route of the database that the name serves already.
    Route,
    /// Get a route for the database that the name is reserved for.
    Claim(H),
    /// Give the name back over the reservation that was read, because no route can be had.
    Release(H),
    /// Bind the name over the reservation that was read.
    Bind(H, R),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, R, F> {
    /// The name serves the database, or did when it was read.
    Serving,
    /// The name is reserved for the database.
    Reserved(H),
    /// The name is free, or whatever holds it gives way.
    Free(H),
    /// Another database holds the name and does not give way.
    Taken,
    /// The reservation was sent. The next reading shows whether it stands.
    Sent,
    Routed(R),
    Claimed(H, R),
    /// The database gets no route here, and never by this reservation.
    Closed(H, F),
    Released,
    Bound(R),
    /// Somebody else changed the register after it was read.
    Moved,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The register changed. The next attempt reads it again.
    Again,
    Taken,
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage<F> {
    Reading,
    Reserving,
    Routing,
    Claiming,
    Releasing(F),
    Binding,
}

/// An attempt that waits for the answer to one act.
pub struct BindRun<F> {
    pub stage: Stage<F>,
}

pub type End<R, F> = Result<R, Unfinished<F>>;
pub type Turn<H, R, F> = Next<Act<H, R>, BindRun<F>, End<R, F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the name at hand. They have no definition, so whatever is proved holds for every history.

/// The register bound the name to the database.
pub uninterp spec fn serving() -> bool;
/// `held` is a register that reserves the name for the database.
pub uninterp spec fn reserves<H>(held: H) -> bool;
/// `held` is a register that a reservation for the database may go over.
pub uninterp spec fn gives_way<H>(held: H) -> bool;
/// `route` leads to the database.
pub uninterp spec fn leads_there<R>(route: R) -> bool;
/// The pool takes no route for the database.
pub uninterp spec fn closed<F>(why: F) -> bool;

pub open spec fn answered<H, R, F>(act: Act<H, R>, told: Told<H, R, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Serving) => serving(),
        (Act::Read, Told::Reserved(held)) => reserves(held),
        (Act::Read, Told::Free(held)) => gives_way(held),
        (Act::Read, Told::Taken) => true,
        (Act::Reserve(_), Told::Sent) => true,
        (Act::Route, Told::Routed(route)) => leads_there(route),
        (Act::Claim(before), Told::Claimed(held, route)) => held == before && leads_there(route),
        (Act::Claim(before), Told::Closed(held, why)) => held == before && closed(why),
        (Act::Release(_), Told::Released) => true,
        (Act::Bind(held, before), Told::Bound(route)) => route == before && (reserves(held) ==> serving()),
        (Act::Bind(_, _), Told::Moved) => true,
        _ => false,
    }
}

pub open spec fn asked<H, R, F>(act: Act<H, R>, stage: Stage<F>) -> Turn<H, R, F> { Next::Ask(act, BindRun { stage }) }

pub open spec fn ended<H, R, F>(end: End<R, F>) -> Turn<H, R, F> { Next::Done(end) }

impl<F> BindRun<F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H, R>(self, act: Act<H, R>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Reserving, Act::Reserve(held)) => gives_way(held),
            (Stage::Routing, Act::Route) => serving(),
            (Stage::Claiming, Act::Claim(held)) => reserves(held),
            (Stage::Releasing(why), Act::Release(held)) => reserves(held) && closed(why),
            (Stage::Binding, Act::Bind(held, route)) => reserves(held) && leads_there(route),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 2,
            Stage::Claiming => 1,
            _ => 0,
        })
    }
}

impl<H, R, F> Law<Act<H, R>, Told<H, R, F>, End<R, F>> for BindRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H, R>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, R>, answer: Told<H, R, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<R, F>) -> bool { end matches Ok(route) ==> serving() && leads_there(route) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H, R>, Told<H, R, F>, End<R, F>, BindRun<F>>(out, ()),
        out == asked::<H, R, F>(Act::Read, Stage::Reading),
))]
pub fn begin<H, R, F>() -> Turn<H, R, F> {
    Next::Ask(Act::Read, BindRun { stage: Stage::Reading })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<F> BindRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H, R>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H, R>, Told<H, R, F>, End<R, F>, BindRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Serving) => out == asked::<H, R, F>(Act::Route, Stage::Routing),
                (Stage::Reading, Told::Reserved(held)) => out == asked::<H, R, F>(Act::Claim(held), Stage::Claiming),
                (Stage::Reading, Told::Free(held)) => out == asked::<H, R, F>(Act::Reserve(held), Stage::Reserving),
                (Stage::Reading, Told::Taken) => out == ended::<H, R, F>(Err(Unfinished::Taken)),
                (Stage::Reserving, Told::Sent) => out == ended::<H, R, F>(Err(Unfinished::Again)),
                (Stage::Routing, Told::Routed(route)) => out == ended::<H, R, F>(Ok(route)),
                (Stage::Claiming, Told::Claimed(held, route)) =>
                    out == asked::<H, R, F>(Act::Bind(held, route), Stage::Binding),
                (Stage::Claiming, Told::Closed(held, why)) =>
                    out == asked::<H, R, F>(Act::Release(held), Stage::Releasing(why)),
                (Stage::Releasing(why), Told::Released) => out == ended::<H, R, F>(Err(Unfinished::Failed(why))),
                (Stage::Binding, Told::Bound(route)) => out == ended::<H, R, F>(Ok(route)),
                (Stage::Binding, Told::Moved) => out == ended::<H, R, F>(Err(Unfinished::Again)),
                (_, Told::Failed(why)) => out == ended::<H, R, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<H, R, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<H, R>(self, told: Told<H, R, F>) -> Turn<H, R, F> {
        match (self.stage, told) {
            (Stage::Reading, Told::Serving) => Next::Ask(Act::Route, BindRun { stage: Stage::Routing }),
            (Stage::Reading, Told::Reserved(held)) => Next::Ask(Act::Claim(held), BindRun { stage: Stage::Claiming }),
            (Stage::Reading, Told::Free(held)) => Next::Ask(Act::Reserve(held), BindRun { stage: Stage::Reserving }),
            (Stage::Reading, Told::Taken) => Next::Done(Err(Unfinished::Taken)),
            (Stage::Reserving, Told::Sent) => Next::Done(Err(Unfinished::Again)),
            (Stage::Routing, Told::Routed(route)) => Next::Done(Ok(route)),
            (Stage::Claiming, Told::Claimed(held, route)) => Next::Ask(Act::Bind(held, route), BindRun { stage: Stage::Binding }),
            // The refusal is told whether or not the name could be given back: a later attempt finds the reservation.
            (Stage::Claiming, Told::Closed(held, why)) => Next::Ask(Act::Release(held), BindRun { stage: Stage::Releasing(why) }),
            (Stage::Releasing(why), Told::Released) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Binding, Told::Bound(route)) => Next::Done(Ok(route)),
            (Stage::Binding, Told::Moved) => Next::Done(Err(Unfinished::Again)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, R, F> Plan<Act<H, R>, Told<H, R, F>, End<R, F>> for BindRun<F> {
    fn step(self, answer: Told<H, R, F>) -> Turn<H, R, F> {
        self.on(answer)
    }
}
