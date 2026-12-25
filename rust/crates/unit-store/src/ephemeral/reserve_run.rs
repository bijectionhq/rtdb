//! The order in which a read announces the answers that it will record: a marker for each, and then a second look at the fence.
//!
//! A purge first makes another generation and then deletes each marker and each answer that it reaches. So a reader whose
//! second look still shows its own generation has its markers where the purge finds them, and a deleted marker takes the
//! right to fill it along. A reader that looked before its last marker was stored could fill one that no purge ever listed.
//! The confirmation of a batch is one more look, once every answer is held. `verification/verus/witness_fence` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
use super::fence_step::WitnessFence;
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub(super) enum Ask {
    /// Read the fence before anything is stored.
    Look,
    /// Store the marker of the answer with this index, or take over the one that stands.
    Announce(usize),
    /// Read the fence once every marker stands.
    LookAgain,
}

pub(super) enum Told<E> {
    Fence(WitnessFence),
    /// The marker was stored, or the name held something that this reader has no right to fill.
    Announced,
    Failed(E),
}

pub(super) enum Refusal<E> {
    /// A purge or a raised floor ended the read, or an answer is not held.
    Ended,
    Failed(E),
    /// An answer belongs to another request.
    Stray,
}

pub(super) type End<E> = Result<WitnessFence, Refusal<E>>;
pub(super) type Turn<E> = Next<Ask, ReserveRun, End<E>>;

/// What a run is started for: `total` answers, none at a position below `minimum`, of a read that began under `admitted`.
#[derive(Clone, Copy)]
pub(super) struct Wanted {
    pub(super) admitted: WitnessFence,
    pub(super) minimum: u64,
    pub(super) total: usize,
}

pub(super) enum Stage {
    Looking,
    /// Waits for the marker with this index.
    Announcing(usize),
    LookingAgain,
}

pub(super) struct ReserveRun {
    pub(super) stage: Stage,
    pub(super) wanted: Wanted,
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the read at hand. They have no definition, so whatever is proved holds for every history.

/// The provider answered the announcement of the answer with this index.
pub(super) uninterp spec fn announced(index: int) -> bool;
/// The fence was read as this one after every announcement of the run was answered.
pub(super) uninterp spec fn seen_last(fence: WitnessFence) -> bool;

pub(super) open spec fn all_announced(count: int) -> bool {
    forall|index: int| 0 <= index < count ==> #[trigger] announced(index)
}

/// Answers from `minimum` on may be recorded under `fence` by a read that began under `admitted`.
pub(super) open spec fn open_to(fence: WitnessFence, wanted: Wanted) -> bool {
    fence.generation == wanted.admitted.generation && wanted.minimum >= fence.floor
}

pub(super) open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Look, Told::Fence(_)) => true,
        (Ask::Announce(index), Told::Announced) => announced(index as int),
        (Ask::LookAgain, Told::Fence(fence)) => seen_last(fence),
        _ => false,
    }
}

/// What it takes to let a reader fill its markers.
pub(super) open spec fn may_fill(wanted: Wanted, fence: WitnessFence) -> bool {
    all_announced(wanted.total as int) && seen_last(fence) && open_to(fence, wanted)
}

impl ReserveRun {
    pub(super) open spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Looking, Ask::Look) => true,
            (Stage::Announcing(at), Ask::Announce(index)) => at == index && at < self.wanted.total && all_announced(at as int),
            (Stage::LookingAgain, Ask::LookAgain) => all_announced(self.wanted.total as int),
            _ => false,
        }
    }

    pub(super) open spec fn rest(self) -> (nat, nat) {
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
pub(super) fn begin<E>(wanted: Wanted) -> Turn<E> {
    Next::Ask(Ask::Look, ReserveRun { stage: Stage::Looking, wanted })
}

/// The last look before the answers of a batch are acknowledged. `held` of its `slots` answers are held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Ask, Told<E>, End<E>, ReserveRun>(out, Wanted { admitted, minimum, total: 0 }),
        (out is Ask) == (held == slots),
))]
pub(super) fn confirm<E>(admitted: WitnessFence, minimum: u64, held: usize, slots: usize) -> Turn<E> {
    if held != slots { return Next::Done(Err(Refusal::Ended)); }
    Next::Ask(Ask::LookAgain, ReserveRun { stage: Stage::LookingAgain, wanted: Wanted { admitted, minimum, total: 0 } })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for ReserveRun {
    fn step(self, answer: Told<E>) -> Turn<E> {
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
