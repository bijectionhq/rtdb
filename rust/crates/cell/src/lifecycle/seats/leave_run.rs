//! How a database leaves its source for a move, without its I/O: the head is judged, this pool's segments are held, and then
//! the head is fenced for the move.
//!
//! A fenced head serves nobody and belongs to its move, so everything that refuses the move is asked before the fence. The
//! pool is held before it as well: the route leaves the pool after the fence, and then only the hold keeps the pool until the
//! database's segments are dropped from its keepers. `verification/verus/leave_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// Where the source finds a head that selects no move.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Place {
    Ended,
    /// Another pool holds it.
    Elsewhere,
    Hot,
    Parked,
}

/// What the head says against a move.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct Stance {
    pub quarantined: bool,
    /// This very move was refused for good.
    pub retired: bool,
    pub resuming: bool,
    /// The head has versions left for the move.
    pub room: bool,
}

/// Why the source refuses to fence.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Why {
    Ended,
    Elsewhere,
    Quarantined,
    Retired,
    Resuming,
    NoRoom,
}

/// `O` is the head as it was read, and `H` the same head with its standing.
pub enum Act<O, H> {
    /// Read the head and the move that it selects.
    Read,
    /// Check that the database's family holds nothing that it issued, and read what the head says against the move.
    Weigh(O),
    /// Hold this pool for the database's segments.
    Hold(H),
    /// Park the writer under the fence.
    Park(H),
    /// Settle what a stopped writer left pending in the parked head.
    Settle(H),
    /// Fence the parked head at the version that was read, after one more check of the route.
    Fence(H),
}

/// What came of an act. `C` is the cut of the fenced head, and `F` says why an act failed.
pub enum Told<O, H, C, F> {
    /// The head is fenced for this very order.
    Selected(C),
    Seen { place: Place, head: O },
    Weighed { stance: Stance, head: H },
    Held(H),
    /// The head as the settlement left it, with the same standing.
    Settled(H),
    Fenced(C),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// This run fenced nothing.
    Refused(Why),
    /// The answer belongs to another act.
    Odd,
    Failed(F),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Stage {
    Reading,
    Weighing { hot: bool },
    Holding { hot: bool },
    Parking,
    Settling,
    Fencing,
}

/// The source's half of a move, waiting for the answer to one act.
pub struct LeaveRun {
    pub stage: Stage,
}

pub type End<C, F> = Result<C, Unfinished<F>>;
pub type Turn<O, H, C, F> = Next<Act<O, H>, LeaveRun, End<C, F>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The head is in this pool and has not ended.
pub uninterp spec fn here<O>(head: O) -> bool;
/// Nothing on the head speaks against the move: no quarantine, no refusal of it, no Resume, and versions are left.
pub uninterp spec fn clear<H>(head: H) -> bool;
/// The pool cannot retire before the database's segments are dropped from its keepers.
pub uninterp spec fn pool_held() -> bool;
/// No writer's reservation is pending in the parked head.
pub uninterp spec fn at_rest<H>(head: H) -> bool;
/// The head is parked at this cut and selected this move.
pub uninterp spec fn fenced<C>(cut: C) -> bool;

// lean-link: cell_lifecycle = RTDB.System.Multi.CellLifecycle.mayHold
pub open spec fn may_hold(quarantined: bool, retired: bool, resuming: bool, room: bool) -> bool {
    !quarantined && !retired && !resuming && room
}

pub open spec fn free(stance: Stance) -> bool {
    may_hold(stance.quarantined, stance.retired, stance.resuming, stance.room)
}

pub open spec fn answered<O, H, C, F>(act: Act<O, H>, told: Told<O, H, C, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Selected(cut)) => fenced(cut),
        (Act::Read, Told::Seen { place, head }) => place is Hot || place is Parked ==> here(head),
        (Act::Weigh(_), Told::Weighed { stance, head }) => free(stance) ==> clear(head),
        (Act::Hold(asked), Told::Held(head)) => pool_held() && head == asked,
        (Act::Settle(asked), Told::Settled(head)) => at_rest(head) && (clear(asked) ==> clear(head)),
        (Act::Park(_), Told::Fenced(cut)) => fenced(cut),
        (Act::Fence(_), Told::Fenced(cut)) => fenced(cut),
        _ => false,
    }
}

pub open spec fn ask<O, H, C, F>(act: Act<O, H>, stage: Stage) -> Turn<O, H, C, F> { Next::Ask(act, LeaveRun { stage }) }

pub open spec fn ends<O, H, C, F>(end: End<C, F>) -> Turn<O, H, C, F> { Next::Done(end) }

/// The run ends, and nobody is told of a fence.
pub open spec fn stops<O, H, C, F>(out: Turn<O, H, C, F>) -> bool { out matches Next::Done(Err(_)) }

impl LeaveRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<O, H>(self, act: Act<O, H>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Weighing { .. }, Act::Weigh(head)) => here(head),
            (Stage::Holding { .. }, Act::Hold(head)) => clear(head),
            (Stage::Parking, Act::Park(head)) => clear(head) && pool_held(),
            (Stage::Settling, Act::Settle(head)) => clear(head) && pool_held(),
            (Stage::Fencing, Act::Fence(head)) => clear(head) && pool_held() && at_rest(head),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 4,
            Stage::Weighing { .. } => 3,
            Stage::Holding { .. } => 2,
            Stage::Settling => 1,
            _ => 0,
        })
    }
}

impl<O, H, C, F> Law<Act<O, H>, Told<O, H, C, F>, End<C, F>> for LeaveRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<O, H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<O, H>, answer: Told<O, H, C, F>) -> bool { answered(request, answer) }

    /// The desk hears of a cut only when the head is fenced there.
    open spec fn meets(goal: (), end: End<C, F>) -> bool { end matches Ok(cut) ==> fenced(cut) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Why a head at `place` cannot leave this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match place {
        Place::Ended => Some(Why::Ended),
        Place::Elsewhere => Some(Why::Elsewhere),
        _ => None,
    },
))]
fn not_here(place: Place) -> Option<Why> {
    match place {
        Place::Ended => Some(Why::Ended),
        Place::Elsewhere => Some(Why::Elsewhere),
        Place::Hot | Place::Parked => None,
    }
}

/// The first thing on the head that refuses the move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> free(stance),
        out == if stance.quarantined { Some(Why::Quarantined) } else if stance.retired { Some(Why::Retired) }
            else if stance.resuming { Some(Why::Resuming) } else if !stance.room { Some(Why::NoRoom) } else { None },
))]
fn refusal(stance: Stance) -> Option<Why> {
    if stance.quarantined {
        Some(Why::Quarantined)
    } else if stance.retired {
        Some(Why::Retired)
    } else if stance.resuming {
        Some(Why::Resuming)
    } else if !stance.room {
        Some(Why::NoRoom)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Act<O, H>, Told<O, H, C, F>, End<C, F>, LeaveRun>(out, ()),
        out == ask::<O, H, C, F>(Act::Read, Stage::Reading),
))]
pub fn begin<O, H, C, F>() -> Turn<O, H, C, F> {
    Next::Ask(Act::Read, LeaveRun { stage: Stage::Reading })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LeaveRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<O, H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<O, H>, Told<O, H, C, F>, End<C, F>, LeaveRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Selected(cut)) => out == ends::<O, H, C, F>(Ok(cut)),
                (Stage::Reading, Told::Seen { place, head }) => match place {
                    Place::Hot => out == ask::<O, H, C, F>(Act::Weigh(head), Stage::Weighing { hot: true }),
                    Place::Parked => out == ask::<O, H, C, F>(Act::Weigh(head), Stage::Weighing { hot: false }),
                    _ => stops(out),
                },
                (Stage::Weighing { hot }, Told::Weighed { stance, head }) => if free(stance) {
                    out == ask::<O, H, C, F>(Act::Hold(head), Stage::Holding { hot })
                } else {
                    stops(out)
                },
                (Stage::Holding { hot }, Told::Held(head)) => if hot {
                    out == ask::<O, H, C, F>(Act::Park(head), Stage::Parking)
                } else {
                    out == ask::<O, H, C, F>(Act::Settle(head), Stage::Settling)
                },
                (Stage::Settling, Told::Settled(head)) => out == ask::<O, H, C, F>(Act::Fence(head), Stage::Fencing),
                (Stage::Parking | Stage::Fencing, Told::Fenced(cut)) => out == ends::<O, H, C, F>(Ok(cut)),
                (_, Told::Failed(why)) => out == ends::<O, H, C, F>(Err(Unfinished::Failed(why))),
                _ => stops(out),
            },
    ))]
    pub fn on<O, H, C, F>(self, told: Told<O, H, C, F>) -> Turn<O, H, C, F> {
        match (self.stage, told) {
            // A retry of the same order: the fence stands, and the destination goes on from its cut.
            (Stage::Reading, Told::Selected(cut)) => Next::Done(Ok(cut)),
            (Stage::Reading, Told::Seen { place, head }) => match not_here(place) {
                Some(why) => Next::Done(Err(Unfinished::Refused(why))),
                None => Next::Ask(Act::Weigh(head), LeaveRun { stage: Stage::Weighing { hot: matches!(place, Place::Hot) } }),
            },
            (Stage::Weighing { hot }, Told::Weighed { stance, head }) => match refusal(stance) {
                Some(why) => Next::Done(Err(Unfinished::Refused(why))),
                None => Next::Ask(Act::Hold(head), LeaveRun { stage: Stage::Holding { hot } }),
            },
            (Stage::Holding { hot: true }, Told::Held(head)) => Next::Ask(Act::Park(head), LeaveRun { stage: Stage::Parking }),
            (Stage::Holding { hot: false }, Told::Held(head)) =>
                Next::Ask(Act::Settle(head), LeaveRun { stage: Stage::Settling }),
            (Stage::Settling, Told::Settled(head)) => Next::Ask(Act::Fence(head), LeaveRun { stage: Stage::Fencing }),
            (Stage::Parking | Stage::Fencing, Told::Fenced(cut)) => Next::Done(Ok(cut)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Odd)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<O, H, C, F> Plan<Act<O, H>, Told<O, H, C, F>, End<C, F>> for LeaveRun {
    fn step(self, answer: Told<O, H, C, F>) -> Turn<O, H, C, F> {
        self.on(answer)
    }
}
