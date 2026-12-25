//! How the desk takes an open attach of a prepared fork to its end, without its I/O. The client's retry and the recovery of an
//! attach that no client came back for take the same steps from here, also at the same time.
//!
//! The placement and the name are reserved, the head moves there, the route is published, the source is marked, and then the
//! attach is recorded as ended. A fork can end meanwhile. Whoever ends it writes that first and gives the attach's reservations up
//! after it. So the attach is read again after its reservation, and a run that finds it over gives up what it reserved.
//! `verification/verus/attach_run` mounts this file. `RTDB.System.Multi.ForkPlacement` has the states of the head and the route
//! under any order of such runs.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// `D` is the pool that was reserved, `P` the fork as it was published there, and `T` the open attach as it was read last.
pub enum Act<D, P, T> {
    /// Hold the pool and the name.
    Reserve,
    /// Read whether the attach is still open.
    Recheck,
    /// Give up what was reserved. A published fork keeps its route.
    Release,
    /// Read whether the fork has its route.
    Route(D),
    /// Move the head there.
    Carry(D),
    /// Publish the route at the pool that holds the head.
    Publish(D),
    /// Mark the source as left.
    Mark(P),
    /// Read whether the attach is recorded as ended, which follows its mark.
    Confirm(P),
    /// Read the attach for its last write.
    Close(P),
    /// Record the end of the attach over what was read.
    Record(T, P),
}

/// What came of an act. `O` is the recorded outcome of the attach, and `F` says why an act failed.
pub enum Told<D, P, T, O, F> {
    /// `moves` says that the pool is not the one that holds the prepared fork.
    Reserved { at: D, moves: bool },
    Open,
    /// The attach is recorded with this outcome.
    Attached(O),
    /// The fork ended before its attach did.
    Over,
    Released,
    Routed(D),
    Unrouted(D),
    Carried(D),
    /// The source ended the fork instead of letting it go.
    Refused(F),
    NotCarried { at: D, why: F },
    Published(P),
    /// The answer names another database or another pool.
    Misplaced,
    Marked(P),
    NotMarked { fork: P, why: F },
    Closing(T, P),
    /// Another attach stands there.
    Another,
    /// No attach stands there.
    Gone,
    /// Another write came first.
    Moved,
    /// The answer belongs to another act.
    Odd,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

/// Why the caller does not hear of a published fork.
pub enum Unattached<F> {
    /// The fork ended first, and nothing is reserved for it.
    Ended,
    Misplaced,
    Another,
    Gone,
    Moved,
    /// The answer belongs to another act.
    Odd,
    Failed(F),
}

/// Why the attach is read again.
pub enum Held<D, F> {
    Reserved { at: D, moves: bool },
    /// The reservation failed, and part of it can stand.
    NotReserved(F),
    /// The head did not move, and no route stands.
    NotCarried(F),
}

pub enum Stage<D, O, F> {
    Reserving,
    Rechecking(Held<D, F>),
    /// The run ends like this after the release.
    Releasing(End<O, F>),
    Routing,
    Carrying,
    /// The move failed like this. Another run of the same attach may have finished it.
    RoutingAfter(F),
    Publishing { moves: bool },
    Marking,
    /// The mark failed like this.
    Confirming(F),
    Closing,
    Recording,
}

/// An attach that waits for the answer to one act.
pub struct AttachRun<D, O, F> {
    pub stage: Stage<D, O, F>,
}

pub type End<O, F> = Result<O, Unattached<F>>;
pub type Turn<D, P, T, O, F> = Next<Act<D, P, T>, AttachRun<D, O, F>, End<O, F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the attach at hand. They have no definition, so whatever is proved holds for every history.

/// The route and the name are held for the fork at this pool.
pub uninterp spec fn reserved<D>(at: D) -> bool;
/// The attach was read as open after the reservation, so whoever ends the fork gives the reservation up.
pub uninterp spec fn watched() -> bool;
/// The pool has the head of the fork.
pub uninterp spec fn placed<D>(at: D) -> bool;
/// The route leads to the fork.
pub uninterp spec fn published<P>(fork: P) -> bool;
/// Nothing at the preparation pool leads to the fork any more.
pub uninterp spec fn marked() -> bool;
/// The attach is recorded as ended with this outcome.
pub uninterp spec fn recorded<O>(outcome: O) -> bool;
/// The fork ended.
pub uninterp spec fn over() -> bool;
/// Nothing is reserved for an unpublished fork.
pub uninterp spec fn released() -> bool;

pub open spec fn answered<D, P, T, O, F>(act: Act<D, P, T>, told: Told<D, P, T, O, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (_, Told::Odd) => true,
        (Act::Reserve, Told::Reserved { at, moves }) => reserved(at) && (!moves ==> placed(at) && marked()),
        (Act::Recheck, Told::Open) => watched(),
        (Act::Recheck, Told::Attached(outcome)) => recorded(outcome),
        (Act::Recheck, Told::Over) => over(),
        (Act::Release, Told::Released) => released(),
        (Act::Route(asked), Told::Routed(at)) => at == asked && placed(at),
        (Act::Route(asked), Told::Unrouted(at)) => at == asked,
        (Act::Carry(asked), Told::Carried(at)) => at == asked && placed(at),
        (Act::Carry(_), Told::Refused(_)) => true,
        (Act::Carry(asked), Told::NotCarried { at, .. }) => at == asked,
        (Act::Publish(_), Told::Published(fork)) => published(fork),
        (Act::Publish(_), Told::Misplaced) => true,
        (Act::Mark(asked), Told::Marked(fork)) => fork == asked && marked(),
        (Act::Mark(asked), Told::NotMarked { fork, .. }) => fork == asked,
        (Act::Confirm(asked), Told::Marked(fork)) => fork == asked && marked(),
        (Act::Confirm(_), Told::Open) => true,
        (Act::Close(asked), Told::Closing(_, fork)) => fork == asked,
        (Act::Close(_), Told::Attached(outcome)) => recorded(outcome),
        (Act::Close(_), Told::Over) => over(),
        (Act::Close(_), Told::Another | Told::Gone) => true,
        (Act::Record(_, _), Told::Attached(outcome)) => recorded(outcome),
        (Act::Record(_, _), Told::Moved) => true,
        _ => false,
    }
}

pub open spec fn ask<D, P, T, O, F>(act: Act<D, P, T>, stage: Stage<D, O, F>) -> Turn<D, P, T, O, F> {
    Next::Ask(act, AttachRun { stage })
}

pub open spec fn ends<D, P, T, O, F>(end: End<O, F>) -> Turn<D, P, T, O, F> { Next::Done(end) }

/// The run ends, and nobody is told of a published fork.
pub open spec fn stops<D, P, T, O, F>(out: Turn<D, P, T, O, F>) -> bool {
    out matches Next::Done(Err(why)) && !(why is Ended)
}

/// What is known of `end` before the release.
pub open spec fn known<O, F>(end: End<O, F>) -> bool {
    match end {
        Ok(outcome) => recorded(outcome),
        Err(Unattached::Ended) => over(),
        Err(_) => true,
    }
}

impl<D, O, F> AttachRun<D, O, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<P, T>(self, act: Act<D, P, T>) -> bool {
        match (self.stage, act) {
            (Stage::Reserving, Act::Reserve) => true,
            (Stage::Rechecking(Held::Reserved { at, moves }), Act::Recheck) =>
                reserved(at) && (!moves ==> placed(at) && marked()),
            (Stage::Rechecking(_), Act::Recheck) => true,
            (Stage::Releasing(end), Act::Release) => known(end),
            (Stage::Routing, Act::Route(at)) => reserved(at) && watched(),
            (Stage::Carrying, Act::Carry(at)) => reserved(at) && watched(),
            (Stage::RoutingAfter(_), Act::Route(at)) => reserved(at) && watched(),
            (Stage::Publishing { moves }, Act::Publish(at)) =>
                reserved(at) && watched() && placed(at) && (!moves ==> marked()),
            (Stage::Marking, Act::Mark(fork)) => published(fork),
            (Stage::Confirming(_), Act::Confirm(fork)) => published(fork),
            (Stage::Closing, Act::Close(fork)) => published(fork) && marked(),
            (Stage::Recording, Act::Record(_, fork)) => published(fork) && marked(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reserving => 10,
            Stage::Rechecking(Held::Reserved { .. }) => 9,
            Stage::Routing => 8,
            Stage::Carrying => 7,
            Stage::RoutingAfter(_) => 6,
            Stage::Publishing { .. } => 5,
            Stage::Marking => 4,
            Stage::Confirming(_) => 3,
            Stage::Closing => 2,
            Stage::Recording | Stage::Rechecking(_) => 1,
            Stage::Releasing(_) => 0,
        })
    }
}

impl<D, P, T, O, F> Law<Act<D, P, T>, Told<D, P, T, O, F>, End<O, F>> for AttachRun<D, O, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<D, P, T>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<D, P, T>, answer: Told<D, P, T, O, F>) -> bool { answered(request, answer) }

    /// A published fork is told only once that is recorded, and an ended one only after its reservations were given up.
    open spec fn meets(goal: (), end: End<O, F>) -> bool { known(end) && (end matches Err(Unattached::Ended) ==> released()) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Finishes an attach that was read as open, with its name taken.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<D, P, T>, Told<D, P, T, O, F>, End<O, F>, AttachRun<D, O, F>>(out, ()),
        out == ask::<D, P, T, O, F>(Act::Reserve, Stage::Reserving),
))]
pub fn begin<D, P, T, O, F>() -> Turn<D, P, T, O, F> {
    Next::Ask(Act::Reserve, AttachRun { stage: Stage::Reserving })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<D, O, F> AttachRun<D, O, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<D, P, T>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<D, P, T>, Told<D, P, T, O, F>, End<O, F>, AttachRun<D, O, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reserving, Told::Reserved { at, moves }) =>
                    out == ask::<D, P, T, O, F>(Act::Recheck, Stage::Rechecking(Held::Reserved { at, moves })),
                (Stage::Reserving, Told::Failed(why)) =>
                    out == ask::<D, P, T, O, F>(Act::Recheck, Stage::Rechecking(Held::NotReserved(why))),
                (Stage::Rechecking(_), Told::Attached(outcome)) =>
                    out == ask::<D, P, T, O, F>(Act::Release, Stage::Releasing(Ok(outcome))),
                (Stage::Rechecking(_) | Stage::Closing, Told::Over) =>
                    out == ask::<D, P, T, O, F>(Act::Release, Stage::Releasing(Err(Unattached::Ended))),
                (Stage::Rechecking(Held::Reserved { at, moves }), Told::Open) => if moves {
                    out == ask::<D, P, T, O, F>(Act::Route(at), Stage::Routing)
                } else {
                    out == ask::<D, P, T, O, F>(Act::Publish(at), Stage::Publishing { moves })
                },
                (Stage::Rechecking(Held::NotReserved(why) | Held::NotCarried(why)), Told::Open) =>
                    out == ends::<D, P, T, O, F>(Err(Unattached::Failed(why))),
                (Stage::Releasing(end), Told::Released) => out == ends::<D, P, T, O, F>(end),
                (Stage::Routing | Stage::RoutingAfter(_), Told::Routed(at)) | (Stage::Carrying, Told::Carried(at)) =>
                    out == ask::<D, P, T, O, F>(Act::Publish(at), Stage::Publishing { moves: true }),
                (Stage::Routing, Told::Unrouted(at)) => out == ask::<D, P, T, O, F>(Act::Carry(at), Stage::Carrying),
                (Stage::Carrying, Told::Refused(why)) =>
                    out == ask::<D, P, T, O, F>(Act::Release, Stage::Releasing(Err(Unattached::Failed(why)))),
                (Stage::Carrying, Told::NotCarried { at, why }) =>
                    out == ask::<D, P, T, O, F>(Act::Route(at), Stage::RoutingAfter(why)),
                (Stage::RoutingAfter(why), Told::Unrouted(_)) =>
                    out == ask::<D, P, T, O, F>(Act::Recheck, Stage::Rechecking(Held::NotCarried(why))),
                (Stage::Publishing { moves }, Told::Published(fork)) => if moves {
                    out == ask::<D, P, T, O, F>(Act::Mark(fork), Stage::Marking)
                } else {
                    out == ask::<D, P, T, O, F>(Act::Close(fork), Stage::Closing)
                },
                (Stage::Marking | Stage::Confirming(_), Told::Marked(fork)) =>
                    out == ask::<D, P, T, O, F>(Act::Close(fork), Stage::Closing),
                (Stage::Marking, Told::NotMarked { fork, why }) =>
                    out == ask::<D, P, T, O, F>(Act::Confirm(fork), Stage::Confirming(why)),
                (Stage::Confirming(why), Told::Open) => out == ends::<D, P, T, O, F>(Err(Unattached::Failed(why))),
                (Stage::Closing, Told::Closing(open, fork)) =>
                    out == ask::<D, P, T, O, F>(Act::Record(open, fork), Stage::Recording),
                (Stage::Closing | Stage::Recording, Told::Attached(outcome)) => out == ends::<D, P, T, O, F>(Ok(outcome)),
                (_, Told::Failed(why)) => out == ends::<D, P, T, O, F>(Err(Unattached::Failed(why))),
                _ => stops(out),
            },
    ))]
    pub fn on<P, T>(self, told: Told<D, P, T, O, F>) -> Turn<D, P, T, O, F> {
        match (self.stage, told) {
            (Stage::Reserving, Told::Reserved { at, moves }) =>
                Next::Ask(Act::Recheck, AttachRun { stage: Stage::Rechecking(Held::Reserved { at, moves }) }),
            // A failed reservation can stand in part, so the attach is read again after it too.
            (Stage::Reserving, Told::Failed(why)) =>
                Next::Ask(Act::Recheck, AttachRun { stage: Stage::Rechecking(Held::NotReserved(why)) }),
            (Stage::Rechecking(_), Told::Attached(outcome)) =>
                Next::Ask(Act::Release, AttachRun { stage: Stage::Releasing(Ok(outcome)) }),
            (Stage::Rechecking(_) | Stage::Closing, Told::Over) =>
                Next::Ask(Act::Release, AttachRun { stage: Stage::Releasing(Err(Unattached::Ended)) }),
            (Stage::Rechecking(Held::Reserved { at, moves: true }), Told::Open) =>
                Next::Ask(Act::Route(at), AttachRun { stage: Stage::Routing }),
            (Stage::Rechecking(Held::Reserved { at, moves: false }), Told::Open) =>
                Next::Ask(Act::Publish(at), AttachRun { stage: Stage::Publishing { moves: false } }),
            (Stage::Rechecking(Held::NotReserved(why) | Held::NotCarried(why)), Told::Open) =>
                Next::Done(Err(Unattached::Failed(why))),
            (Stage::Releasing(end), Told::Released) => Next::Done(end),
            (Stage::Routing | Stage::RoutingAfter(_), Told::Routed(at)) | (Stage::Carrying, Told::Carried(at)) =>
                Next::Ask(Act::Publish(at), AttachRun { stage: Stage::Publishing { moves: true } }),
            (Stage::Routing, Told::Unrouted(at)) => Next::Ask(Act::Carry(at), AttachRun { stage: Stage::Carrying }),
            // A retry answers the same until the fork's disposal.
            (Stage::Carrying, Told::Refused(why)) =>
                Next::Ask(Act::Release, AttachRun { stage: Stage::Releasing(Err(Unattached::Failed(why))) }),
            (Stage::Carrying, Told::NotCarried { at, why }) =>
                Next::Ask(Act::Route(at), AttachRun { stage: Stage::RoutingAfter(why) }),
            (Stage::RoutingAfter(why), Told::Unrouted(_)) =>
                Next::Ask(Act::Recheck, AttachRun { stage: Stage::Rechecking(Held::NotCarried(why)) }),
            (Stage::Publishing { moves: true }, Told::Published(fork)) =>
                Next::Ask(Act::Mark(fork), AttachRun { stage: Stage::Marking }),
            (Stage::Publishing { moves: false }, Told::Published(fork)) =>
                Next::Ask(Act::Close(fork), AttachRun { stage: Stage::Closing }),
            (Stage::Marking | Stage::Confirming(_), Told::Marked(fork)) =>
                Next::Ask(Act::Close(fork), AttachRun { stage: Stage::Closing }),
            // The end of the attach follows the mark and ends its authority, so the mark is done where that end stands.
            (Stage::Marking, Told::NotMarked { fork, why }) =>
                Next::Ask(Act::Confirm(fork), AttachRun { stage: Stage::Confirming(why) }),
            (Stage::Confirming(why), Told::Open) => Next::Done(Err(Unattached::Failed(why))),
            (Stage::Closing, Told::Closing(open, fork)) =>
                Next::Ask(Act::Record(open, fork), AttachRun { stage: Stage::Recording }),
            (Stage::Closing | Stage::Recording, Told::Attached(outcome)) => Next::Done(Ok(outcome)),
            (_, Told::Failed(why)) => Next::Done(Err(Unattached::Failed(why))),
            (_, Told::Misplaced) => Next::Done(Err(Unattached::Misplaced)),
            (_, Told::Another) => Next::Done(Err(Unattached::Another)),
            (_, Told::Gone) => Next::Done(Err(Unattached::Gone)),
            (_, Told::Moved) => Next::Done(Err(Unattached::Moved)),
            (_, _) => Next::Done(Err(Unattached::Odd)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<D, P, T, O, F> Plan<Act<D, P, T>, Told<D, P, T, O, F>, End<O, F>> for AttachRun<D, O, F> {
    fn step(self, answer: Told<D, P, T, O, F>) -> Turn<D, P, T, O, F> {
        self.on(answer)
    }
}
