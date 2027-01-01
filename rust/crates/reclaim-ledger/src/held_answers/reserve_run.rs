//! The order in which a read announces the answers that it will record: a marker for each, and then a second look at the fence.
//!
//! A purge first makes another generation and then deletes each marker and each answer that it reaches. So a reader whose
//! second look still shows its own generation has its markers where the purge finds them, and a deleted marker takes the
//! right to fill it along. A reader that looked before its last marker was stored could fill one that no purge ever listed.
//! The confirmation of a batch is one more look, once every answer is held. `verification/verus/witness_fence` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
use rtdb_unit_store::ephemeral::WitnessFence;
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

pub enum Ask {
    /// Read the fence before anything is stored.
    Look,
    /// Store the marker of the answer with this index, or take over the one that stands.
    Announce(usize),
    /// Read the fence once every marker stands.
    LookAgain,
}

pub enum Told<E> {
    Fence(WitnessFence),
    /// The marker was stored, or the name held something that this reader has no right to fill.
    Announced,
    Failed(E),
}

pub enum Refusal<E> {
    /// A purge or a raised floor ended the read, or an answer is not held.
    Ended,
    Failed(E),
    /// An answer belongs to another request.
    Stray,
}

pub type End<E> = Result<WitnessFence, Refusal<E>>;
pub type Turn<E> = Next<Ask, ReserveRun, End<E>>;

/// What a run is started for: `total` answers, none at a position below `minimum`, of a read that began under `admitted`.
#[derive(Clone, Copy)]
pub struct Wanted {
    pub admitted: WitnessFence,
    pub minimum: u64,
    pub total: usize,
}

pub enum Stage {
    Looking,
    /// Waits for the marker with this index.
    Announcing(usize),
    LookingAgain,
}

pub struct ReserveRun {
    pub stage: Stage,
    pub wanted: Wanted,
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the read at hand. They have no definition, so whatever is proved holds for every history.

/// The provider answered the announcement of the answer with this index.
pub uninterp spec fn announced(index: int) -> bool;
/// The fence was read as this one after every announcement of the run was answered.
pub uninterp spec fn seen_last(fence: WitnessFence) -> bool;

pub open spec fn all_announced(count: int) -> bool {
    forall|index: int| 0 <= index < count ==> #[trigger] announced(index)
}

/// Answers from `minimum` on may be recorded under `fence` by a read that began under `admitted`.
pub open spec fn open_to(fence: WitnessFence, wanted: Wanted) -> bool {
    fence.generation == wanted.admitted.generation && wanted.minimum >= fence.floor
}

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Look, Told::Fence(_)) => true,
        (Ask::Announce(index), Told::Announced) => announced(index as int),
        (Ask::LookAgain, Told::Fence(fence)) => seen_last(fence),
        _ => false,
    }
}

/// What it takes to let a reader fill its markers.
pub open spec fn may_fill(wanted: Wanted, fence: WitnessFence) -> bool {
    all_announced(wanted.total as int) && seen_last(fence) && open_to(fence, wanted)
}

impl ReserveRun {
    pub open spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Looking, Ask::Look) => true,
            (Stage::Announcing(at), Ask::Announce(index)) => at == index && at < self.wanted.total && all_announced(at as int),
            (Stage::LookingAgain, Ask::LookAgain) => all_announced(self.wanted.total as int),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        match self.stage {
            Stage::Looking => (2, 0),
            Stage::Announcing(at) => (1, if at < self.wanted.total { (self.wanted.total - at) as nat } else { 0 }),
            Stage::LookingAgain => (0, 0),
        }
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for ReserveRun {
    type Goal = Wanted;

    open spec fn goal(&self) -> Wanted { self.wanted }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: Wanted, end: End<E>) -> bool { end matches Ok(fence) ==> may_fill(goal, fence) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures leads::<Ask, Told<E>, End<E>, ReserveRun>(out, wanted)))]
pub fn begin<E>(wanted: Wanted) -> Turn<E> {
    Next::Ask(Ask::Look, ReserveRun { stage: Stage::Looking, wanted })
}

/// The last look before the answers of a batch are acknowledged. `held` of its `slots` answers are held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Ask, Told<E>, End<E>, ReserveRun>(out, Wanted { admitted, minimum, total: 0 }),
        (out is Ask) == (held == slots),
))]
pub fn confirm<E>(admitted: WitnessFence, minimum: u64, held: usize, slots: usize) -> Turn<E> {
    if held != slots { return Next::Done(Err(Refusal::Ended)); }
    Next::Ask(Ask::LookAgain, ReserveRun { stage: Stage::LookingAgain, wanted: Wanted { admitted, minimum, total: 0 } })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for ReserveRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for ReserveRun {
    fn step(self, answer: Told<E>) -> Turn<E> {
        self.on(answer)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReserveRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|ask: Ask| #[trigger] self.asks(ask) && #[trigger] answered(ask, answer)
                ==> leads::<Ask, Told<E>, End<E>, ReserveRun>(out, self.wanted),
            out matches Next::Ask(_, next) ==> fewer(next.rest(), self.rest()),
            out matches Next::Done(Ok(fence)) ==> answer == Told::Fence(fence),
    ))]
    fn on<E>(self, answer: Told<E>) -> Turn<E> {
        let wanted = self.wanted;
        let next = match (self.stage, answer) {
            (Stage::Looking, Told::Fence(fence)) => {
                if !fence.admits(wanted.admitted, wanted.minimum) { return Next::Done(Err(Refusal::Ended)); }
                0
            }
            (Stage::Announcing(at), Told::Announced) => {
                if at >= wanted.total { return Next::Done(Err(Refusal::Stray)); }
                at + 1
            }
            (Stage::LookingAgain, Told::Fence(fence)) => {
                if !fence.admits(wanted.admitted, wanted.minimum) { return Next::Done(Err(Refusal::Ended)); }
                return Next::Done(Ok(fence));
            }
            (_, Told::Failed(error)) => return Next::Done(Err(Refusal::Failed(error))),
            _ => return Next::Done(Err(Refusal::Stray)),
        };
        if next < wanted.total {
            Next::Ask(Ask::Announce(next), ReserveRun { stage: Stage::Announcing(next), wanted })
        } else {
            Next::Ask(Ask::LookAgain, ReserveRun { stage: Stage::LookingAgain, wanted })
        }
    }
}
