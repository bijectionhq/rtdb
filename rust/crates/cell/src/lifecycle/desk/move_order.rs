//! The order of a pool move at the desk, without its I/O. The desk and the balancer take the same steps from here.
//!
//! First the head moves: the source parks and fences it, the destination adopts it, and after a failure the source may be
//! asked to refuse the move for good. Then the caller records what came of it. Last the route follows: a recorded adoption is
//! published, marked at the source and released, and a refused move is aborted.
//!
//! `carry_next` and `route_next` are the whole order. They are the Lean functions of `RTDB.System.Multi.DeskMove` (link area
//! `move_order`), which proves them over the states of the head and the route, whatever other processes do in between.
//! `verification/verus/move_order` mounts this file and holds the two plans to them.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// When a move that failed is put to its source, which can refuse it for good.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
// lean-link: move_order
pub enum Judge {
    /// The caller has another way to end what failed.
    Never,
    /// After a failure that says that the source excludes the move.
    Excluded,
    Always,
}

/// What the caller recorded of a move.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
// lean-link: move_order
pub enum Settled {
    Moved,
    /// The source refused the move for good, or the route never selected it.
    Refused,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Which act of the first half waits for its answer.
// lean-link: move_order
pub enum Carry {
    Fencing,
    Adopting,
    Refusing,
}

/// What an answer says about the act that it follows.
// lean-link: move_order
pub enum Heard {
    Done,
    /// The order holds the route no more. Another finisher released it.
    Over,
    /// The act failed, and the failure says that the source excludes the move.
    Excluded,
    /// The act failed, or nothing says what came of it.
    Failed,
    /// The answer is not the one that was asked for.
    Odd,
}

// lean-link: move_order
pub enum CarryNext {
    Adopt,
    Refuse,
    Moved,
    Refused,
    Stop,
}

/// Which act of the second half waits for its answer.
// lean-link: move_order
pub enum Route {
    Publishing,
    Marking,
    /// The mark failed, and the route is read for whether the order still holds it.
    Asking,
    Releasing,
    Aborting,
}

// lean-link: move_order
pub enum RouteNext {
    Mark,
    Ask,
    Release,
    Over,
    Stop,
}

// lean-link: move_order = RTDB.System.Multi.DeskMove.carryNext
pub open spec fn carry_next(waits: Carry, heard: Heard, judge: Judge) -> CarryNext {
    match heard {
        Heard::Done => match waits {
            Carry::Fencing => CarryNext::Adopt,
            Carry::Adopting => CarryNext::Moved,
            Carry::Refusing => CarryNext::Refused,
        },
        _ => match waits {
            Carry::Refusing => CarryNext::Stop,
            _ => match judge {
                Judge::Never => CarryNext::Stop,
                Judge::Excluded => match heard {
                    Heard::Excluded => CarryNext::Refuse,
                    _ => CarryNext::Stop,
                },
                Judge::Always => CarryNext::Refuse,
            },
        },
    }
}

// lean-link: move_order = RTDB.System.Multi.DeskMove.routeFirst
pub open spec fn route_first(settled: Settled) -> Option<Route> {
    match settled {
        Settled::Moved => Some(Route::Publishing),
        Settled::Refused => Some(Route::Aborting),
        Settled::Other => None,
    }
}

// lean-link: move_order = RTDB.System.Multi.DeskMove.routeNext
pub open spec fn route_next(waits: Route, heard: Heard) -> RouteNext {
    match waits {
        Route::Publishing => match heard {
            Heard::Done => RouteNext::Mark,
            Heard::Over => RouteNext::Over,
            _ => RouteNext::Stop,
        },
        Route::Marking => match heard {
            Heard::Done => RouteNext::Release,
            Heard::Excluded => RouteNext::Ask,
            Heard::Failed => RouteNext::Ask,
            _ => RouteNext::Stop,
        },
        Route::Asking => match heard {
            Heard::Over => RouteNext::Over,
            _ => RouteNext::Stop,
        },
        Route::Releasing => match heard {
            Heard::Done => RouteNext::Over,
            _ => RouteNext::Stop,
        },
        Route::Aborting => match heard {
            Heard::Done => RouteNext::Over,
            _ => RouteNext::Stop,
        },
    }
}

// The facts about the move at hand. They have no definition here: Lean says over which states they hold and that no other
// process takes one back.

/// The source's head is parked at `cut` and selects this move, or did.
pub uninterp spec fn fenced(cut: u64) -> bool;
/// The destination took the head at `cut`.
pub uninterp spec fn adopted(cut: u64) -> bool;
/// This move can never be made. The source answered so, or the route never selected this order: a lost order is never
/// selected later (Lean `MoveClaim.a_lost_order_is_never_selected`), and its abort finds nothing to release.
pub uninterp spec fn excluded() -> bool;
/// The adoption is recorded where every later attempt finds it. A balance move whose class work is gone has no record. The
/// recovery publishes it on the answer of the adoption itself, and until then each later attempt finds the adopted head.
pub uninterp spec fn recorded() -> bool;
/// The route names the destination.
pub uninterp spec fn published() -> bool;
/// The source's copies are gone, and no head selects the move.
pub uninterp spec fn marked() -> bool;
/// The order holds the route no more.
pub uninterp spec fn over() -> bool;

}

/// One act of the first half.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CarryAct {
    /// Park the source's head and select the move on it.
    Fence,
    /// Let the destination take the head at the cut that the source answered.
    Adopt,
    /// Ask the source to refuse the move for good.
    Refuse,
}

/// What came of an act of the first half. `R` is the source's refusal, and `F` says why an act failed.
pub enum CarryTold<R, F> {
    Fenced(u64),
    Adopted(u64),
    Refused(R),
    /// The act failed as it does where the source excludes the move.
    Excluded(F),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
    /// The answer names another database or pool, or belongs to another act.
    Odd,
}

pub enum Carried<R> {
    /// The destination took the head at this position.
    Moved(u64),
    Refused(R),
}

/// Why the move is neither made nor refused. It can still be made.
pub enum Unfinished<F> {
    Failed(F),
    /// The source did not answer with a prepared cut.
    NoCut,
    /// The destination did not confirm the cut of the source.
    OtherCut,
}

pub enum CarryStage<F> {
    Fencing,
    Adopting(u64),
    /// The source is asked to refuse what failed for this reason.
    Refusing(Unfinished<F>),
}

/// The first half of a move, waiting for the answer to one act.
pub struct CarryRun<F> {
    pub judge: Judge,
    pub stage: CarryStage<F>,
}

pub type CarryEnd<R, F> = Result<Carried<R>, Unfinished<F>>;
pub type CarryTurn<R, F> = Next<CarryAct, CarryRun<F>, CarryEnd<R, F>>;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn carried<R, F>(act: CarryAct, told: CarryTold<R, F>) -> bool {
    match (act, told) {
        (CarryAct::Fence, CarryTold::Fenced(cut)) => fenced(cut),
        (CarryAct::Adopt, CarryTold::Adopted(cut)) => adopted(cut),
        (CarryAct::Refuse, CarryTold::Refused(_)) => excluded(),
        (_, CarryTold::Excluded(_) | CarryTold::Failed(_) | CarryTold::Odd) => true,
        _ => false,
    }
}

impl<F> CarryStage<F> {
    pub open spec fn at(self) -> Carry {
        match self {
            CarryStage::Fencing => Carry::Fencing,
            CarryStage::Adopting(_) => Carry::Adopting,
            CarryStage::Refusing(_) => Carry::Refusing,
        }
    }

    /// An adoption counts only at the cut that the source answered.
    pub open spec fn heard<R>(self, told: CarryTold<R, F>) -> Heard {
        match (self, told) {
            (CarryStage::Fencing, CarryTold::Fenced(_)) => Heard::Done,
            (CarryStage::Adopting(cut), CarryTold::Adopted(at)) => if at == cut { Heard::Done } else { Heard::Odd },
            (CarryStage::Refusing(_), CarryTold::Refused(_)) => Heard::Done,
            (_, CarryTold::Excluded(_)) => Heard::Excluded,
            (_, CarryTold::Failed(_)) => Heard::Failed,
            _ => Heard::Odd,
        }
    }
}

pub open spec fn carry_kind<R, F>(out: CarryTurn<R, F>) -> CarryNext {
    match out {
        Next::Ask(CarryAct::Adopt, _) => CarryNext::Adopt,
        Next::Ask(CarryAct::Refuse, _) => CarryNext::Refuse,
        Next::Ask(CarryAct::Fence, _) => CarryNext::Stop,
        Next::Done(Ok(Carried::Moved(_))) => CarryNext::Moved,
        Next::Done(Ok(Carried::Refused(_))) => CarryNext::Refused,
        Next::Done(Err(_)) => CarryNext::Stop,
    }
}

impl<F> CarryRun<F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: CarryAct) -> bool {
        match (self.stage, act) {
            (CarryStage::Fencing, CarryAct::Fence) => true,
            (CarryStage::Adopting(cut), CarryAct::Adopt) => fenced(cut),
            (CarryStage::Refusing(_), CarryAct::Refuse) => !(self.judge is Never),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            CarryStage::Fencing => 2,
            CarryStage::Adopting(_) => 1,
            CarryStage::Refusing(_) => 0,
        })
    }
}

impl<R, F> Law<CarryAct, CarryTold<R, F>, CarryEnd<R, F>> for CarryRun<F> {
    type Goal = Judge;

    open spec fn goal(&self) -> Judge { self.judge }

    open spec fn awaits(&self, request: CarryAct) -> bool { self.asks(request) }

    open spec fn answers(request: CarryAct, answer: CarryTold<R, F>) -> bool { carried(request, answer) }

    /// A move is told as made only at the cut that the source prepared and the destination took, and as refused only on the
    /// word of its source.
    open spec fn meets(goal: Judge, end: CarryEnd<R, F>) -> bool {
        match end {
            Ok(Carried::Moved(cut)) => fenced(cut) && adopted(cut),
            Ok(Carried::Refused(_)) => excluded() && !(goal is Never),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<CarryAct, CarryTold<R, F>, CarryEnd<R, F>, CarryRun<F>>(out, judge),
        out == Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Ask(
            CarryAct::Fence, CarryRun { judge, stage: CarryStage::Fencing }),
))]
pub fn carry<R, F>(judge: Judge) -> CarryTurn<R, F> {
    Next::Ask(CarryAct::Fence, CarryRun { judge, stage: CarryStage::Fencing })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F> CarryRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: CarryAct| #[trigger] self.asks(act) && #[trigger] carried(act, told)
                ==> leads::<CarryAct, CarryTold<R, F>, CarryEnd<R, F>, CarryRun<F>>(out, self.judge),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            carry_kind(out) == carry_next(self.stage.at(), self.stage.heard(told), self.judge),
            told matches CarryTold::Fenced(cut) ==> self.stage is Fencing
                ==> out == Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Ask(
                CarryAct::Adopt, CarryRun { judge: self.judge, stage: CarryStage::Adopting(cut) }),
            told matches CarryTold::Failed(why) ==> !(self.stage is Refusing) ==>
                    out == if self.judge is Always {
                        Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Ask(
                            CarryAct::Refuse,
                            CarryRun { judge: self.judge, stage: CarryStage::Refusing(Unfinished::Failed(why)) })
                    } else {
                        Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Done(Err(Unfinished::Failed(why)))
                    },
            (self.stage, told) matches (CarryStage::Adopting(cut), CarryTold::Adopted(at)) ==> at != cut ==>
                    out == if self.judge is Always {
                        Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Ask(
                            CarryAct::Refuse,
                            CarryRun { judge: self.judge, stage: CarryStage::Refusing(Unfinished::<F>::OtherCut) })
                    } else {
                        Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Done(Err(Unfinished::<F>::OtherCut))
                    },
            self.stage matches CarryStage::Refusing(why) ==> !(told is Refused)
                ==> out == Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Done(Err(why)),
    ))]
    pub fn on<R>(self, told: CarryTold<R, F>) -> CarryTurn<R, F> {
        let judge = self.judge;
        match (self.stage, told) {
            (CarryStage::Fencing, CarryTold::Fenced(cut)) =>
                Next::Ask(CarryAct::Adopt, CarryRun { judge, stage: CarryStage::Adopting(cut) }),
            (CarryStage::Adopting(cut), CarryTold::Adopted(at)) if at == cut => Next::Done(Ok(Carried::Moved(cut))),
            (CarryStage::Refusing(_), CarryTold::Refused(refusal)) => Next::Done(Ok(Carried::Refused(refusal))),
            // The source keeps the move. The caller hears why it failed.
            (CarryStage::Refusing(why), _) => Next::Done(Err(why)),
            (_, CarryTold::Excluded(why)) => match judge {
                Judge::Never => Next::Done(Err(Unfinished::Failed(why))),
                Judge::Excluded | Judge::Always => Self::refuse(judge, Unfinished::Failed(why)),
            },
            (_, CarryTold::Failed(why)) => Self::judged(judge, Unfinished::Failed(why)),
            (CarryStage::Fencing, _) => Self::judged(judge, Unfinished::NoCut),
            (CarryStage::Adopting(_), _) => Self::judged(judge, Unfinished::OtherCut),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Ask(
            CarryAct::Refuse, CarryRun { judge, stage: CarryStage::Refusing(why) }),
    ))]
    fn refuse<R>(judge: Judge, why: Unfinished<F>) -> CarryTurn<R, F> {
        Next::Ask(CarryAct::Refuse, CarryRun { judge, stage: CarryStage::Refusing(why) })
    }

    /// What follows a failure that does not say that the source excludes the move.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ask) <==> carry_next(Carry::Fencing, Heard::Failed, judge) == CarryNext::Refuse,
            out == if judge is Always {
                Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Ask(
                    CarryAct::Refuse, CarryRun { judge, stage: CarryStage::Refusing(why) })
            } else {
                Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Done(Err(why))
            },
    ))]
    fn judged<R>(judge: Judge, why: Unfinished<F>) -> CarryTurn<R, F> {
        match judge {
            Judge::Always => Self::refuse(judge, why),
            Judge::Never | Judge::Excluded => Next::Done(Err(why)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<R, F> Law<CarryAct, CarryTold<R, F>, CarryEnd<R, F>> for CarryRun<F> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, F> Plan<CarryAct, CarryTold<R, F>, CarryEnd<R, F>> for CarryRun<F> {
    fn step(self, answer: CarryTold<R, F>) -> CarryTurn<R, F> {
        self.on(answer)
    }
}

/// One act of the second half. `S` is what the published route says of the move.
pub enum RouteAct<S> {
    /// Let the route name the destination.
    Publish,
    /// Mark the source's name as moved, remove the source's copies and take the move off the head.
    Mark(S),
    /// Read whether the order still holds the route.
    Ask,
    /// Drop the source's hold on the route.
    Release,
    /// Give the route of a refused move back to its source.
    Abort,
}

pub enum RouteTold<S, F> {
    Published(S),
    Marked,
    /// The order still holds the route.
    Held,
    Released,
    Aborted,
    /// The order holds the route no more.
    Over,
    Failed(F),
    Odd,
}

pub enum RouteUnfinished<F> {
    Failed(F),
    /// The source confirmed another move.
    OtherMark,
}

pub enum RouteStage<F> {
    Publishing,
    Marking,
    /// The mark failed for this reason.
    Asking(F),
    Releasing,
    Aborting,
}

/// The second half of a move, waiting for the answer to one act.
pub struct RouteRun<F> {
    pub stage: RouteStage<F>,
}

pub type RouteTurn<S, F> = Next<RouteAct<S>, RouteRun<F>, Result<(), RouteUnfinished<F>>>;

#[cfg(verus_keep_ghost)]
verus! {

/// What the caller has to know before it settles the route.
pub open spec fn settled_so(settled: Settled) -> bool {
    match settled {
        Settled::Moved => recorded(),
        Settled::Refused => excluded(),
        Settled::Other => true,
    }
}

/// An order that is over leaves nothing to do, whichever finisher released it.
pub open spec fn routed<S, F>(act: RouteAct<S>, told: RouteTold<S, F>) -> bool {
    match (act, told) {
        (RouteAct::Publish, RouteTold::Published(_)) => published(),
        (RouteAct::Publish | RouteAct::Ask, RouteTold::Over) => over(),
        (RouteAct::Mark(_), RouteTold::Marked) => marked(),
        (RouteAct::Ask, RouteTold::Held) => true,
        (RouteAct::Release, RouteTold::Released) => over(),
        (RouteAct::Abort, RouteTold::Aborted) => over(),
        (_, RouteTold::Failed(_) | RouteTold::Odd) => true,
        _ => false,
    }
}

impl<F> RouteStage<F> {
    pub open spec fn at(self) -> Route {
        match self {
            RouteStage::Publishing => Route::Publishing,
            RouteStage::Marking => Route::Marking,
            RouteStage::Asking(_) => Route::Asking,
            RouteStage::Releasing => Route::Releasing,
            RouteStage::Aborting => Route::Aborting,
        }
    }

    pub open spec fn heard<S>(self, told: RouteTold<S, F>) -> Heard {
        match (self, told) {
            (RouteStage::Publishing, RouteTold::Published(_)) => Heard::Done,
            (RouteStage::Marking, RouteTold::Marked) => Heard::Done,
            (RouteStage::Releasing, RouteTold::Released) => Heard::Done,
            (RouteStage::Aborting, RouteTold::Aborted) => Heard::Done,
            (_, RouteTold::Over) => Heard::Over,
            (_, RouteTold::Failed(_)) => Heard::Failed,
            _ => Heard::Odd,
        }
    }
}

pub open spec fn route_kind<S, F>(out: RouteTurn<S, F>) -> RouteNext {
    match out {
        Next::Ask(RouteAct::Mark(_), _) => RouteNext::Mark,
        Next::Ask(RouteAct::Ask, _) => RouteNext::Ask,
        Next::Ask(RouteAct::Release, _) => RouteNext::Release,
        Next::Ask(RouteAct::Publish | RouteAct::Abort, _) => RouteNext::Stop,
        Next::Done(Ok(())) => RouteNext::Over,
        Next::Done(Err(_)) => RouteNext::Stop,
    }
}

impl<F> RouteRun<F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<S>(self, act: RouteAct<S>) -> bool {
        match (self.stage, act) {
            (RouteStage::Publishing, RouteAct::Publish) => recorded(),
            (RouteStage::Marking, RouteAct::Mark(_)) => published(),
            (RouteStage::Asking(_), RouteAct::Ask) => published(),
            (RouteStage::Releasing, RouteAct::Release) => marked(),
            (RouteStage::Aborting, RouteAct::Abort) => excluded(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            RouteStage::Publishing => 2,
            RouteStage::Marking => 1,
            _ => 0,
        })
    }
}

impl<S, F> Law<RouteAct<S>, RouteTold<S, F>, Result<(), RouteUnfinished<F>>> for RouteRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: RouteAct<S>) -> bool { self.asks(request) }

    open spec fn answers(request: RouteAct<S>, answer: RouteTold<S, F>) -> bool { routed(request, answer) }

    open spec fn meets(goal: (), end: Result<(), RouteUnfinished<F>>) -> bool { end is Ok ==> over() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the second half of a move that `settled` says the end of. An order that is neither made nor refused has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(turn) ==> settled_so(settled)
            ==> leads::<RouteAct<S>, RouteTold<S, F>, Result<(), RouteUnfinished<F>>, RouteRun<F>>(turn, ()),
        out matches Some(Next::Ask(_, run)) ==> route_first(settled) == Some(run.stage.at()),
        out is None <==> route_first(settled) is None,
        out matches Some(turn) ==> turn is Ask,
))]
pub fn settle<S, F>(settled: Settled) -> Option<RouteTurn<S, F>> {
    match settled {
        Settled::Moved => Some(Next::Ask(RouteAct::Publish, RouteRun { stage: RouteStage::Publishing })),
        Settled::Refused => Some(Next::Ask(RouteAct::Abort, RouteRun { stage: RouteStage::Aborting })),
        Settled::Other => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F> RouteRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: RouteAct<S>| #[trigger] self.asks(act) && #[trigger] routed(act, told)
                ==> leads::<RouteAct<S>, RouteTold<S, F>, Result<(), RouteUnfinished<F>>, RouteRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            route_kind(out) == route_next(self.stage.at(), self.stage.heard(told)),
            (self.stage, told) matches (RouteStage::Marking, RouteTold::Failed(why))
                ==> out == Next::<RouteAct<S>, RouteRun<F>, Result<(), RouteUnfinished<F>>>::Ask(
                    RouteAct::Ask, RouteRun { stage: RouteStage::Asking(why) }),
            (self.stage, told) matches (RouteStage::Asking(why), RouteTold::Held)
                ==> out == Next::<RouteAct<S>, RouteRun<F>, Result<(), RouteUnfinished<F>>>::Done(
                    Err(RouteUnfinished::Failed(why))),
    ))]
    pub fn on<S>(self, told: RouteTold<S, F>) -> RouteTurn<S, F> {
        match (self.stage, told) {
            (RouteStage::Publishing, RouteTold::Published(source)) =>
                Next::Ask(RouteAct::Mark(source), RouteRun { stage: RouteStage::Marking }),
            (RouteStage::Marking, RouteTold::Marked) => Next::Ask(RouteAct::Release, RouteRun { stage: RouteStage::Releasing }),
            // The mark's authority ends with the hold on the route, so the route is asked first.
            (RouteStage::Marking, RouteTold::Failed(why)) =>
                Next::Ask(RouteAct::Ask, RouteRun { stage: RouteStage::Asking(why) }),
            (RouteStage::Publishing | RouteStage::Asking(_), RouteTold::Over) => Next::Done(Ok(())),
            (RouteStage::Releasing, RouteTold::Released) => Next::Done(Ok(())),
            (RouteStage::Aborting, RouteTold::Aborted) => Next::Done(Ok(())),
            (RouteStage::Asking(why), RouteTold::Held) => Next::Done(Err(RouteUnfinished::Failed(why))),
            (_, RouteTold::Failed(why)) => Next::Done(Err(RouteUnfinished::Failed(why))),
            (_, _) => Next::Done(Err(RouteUnfinished::OtherMark)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<S, F> Law<RouteAct<S>, RouteTold<S, F>, Result<(), RouteUnfinished<F>>> for RouteRun<F> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S, F> Plan<RouteAct<S>, RouteTold<S, F>, Result<(), RouteUnfinished<F>>> for RouteRun<F> {
    fn step(self, answer: RouteTold<S, F>) -> RouteTurn<S, F> {
        self.on(answer)
    }
}
