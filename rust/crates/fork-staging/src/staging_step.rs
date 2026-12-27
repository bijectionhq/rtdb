//! What may happen to a fork's staging attempt and to one upload in it. The attempt's row decides together with what the
//! caller names, so the order of two callers is the order of their exchanges.
//! Verus area `fork_staging`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most uploads that one attempt holds at a time.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_LIVE_UPLOADS: usize = 64;

/// How far the attempt is. Only a writing attempt admits uploads and lets them send.
#[derive(Clone, Copy)]
pub(super) enum Stage {
    Preparing,
    Writing,
    /// Closed, and no debt was counted yet.
    Draining,
    /// Closed, with the uploads that a provider still has to answer for.
    Owing,
    Finished,
}

/// What the row records under the id of the upload that the caller names.
pub(super) enum Slot {
    Absent,
    /// The upload as the caller names it.
    Named,
    /// The upload as this change would leave it.
    Reached,
    Other,
}

/// How much of the provider's upload the row knows.
#[derive(Clone, Copy)]
pub(super) enum Custody {
    /// The provider was not asked yet, or its answer was not recorded.
    Unarmed,
    /// The provider has an upload that nobody may send to.
    Allocated,
    /// The writer may send.
    Attached,
}

/// What a provider said of an upload that it was asked to end.
pub(super) enum Evidence {
    /// Of an allocation: whether it is released.
    Allocation { released: bool },
    /// Of an attachment: whether nothing can arrive through it any more.
    Transfer { settled: bool },
}

/// What the attempt is after a change.
pub(super) enum Next {
    /// It still has to be finished by its writer or by the collection.
    Unfinished,
    Finished,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `id` comes behind the upload that had the last turn.
pub open spec fn behind(after: Option<u128>, id: u128) -> bool {
    match after { Some(last) => last < id, None => true }
}

/// `turn` is the first upload behind the last turn, or the first of all where none is behind it.
pub open spec fn is_next_turn(ids: Seq<u128>, after: Option<u128>, turn: int) -> bool {
    &&& 0 <= turn < ids.len()
    &&& (behind(after, ids[turn]) && forall|k: int| 0 <= k < turn ==> !behind(after, #[trigger] ids[k]))
        || (turn == 0 && forall|k: int| 0 <= k < ids.len() ==> !behind(after, #[trigger] ids[k]))
}

}

/// Records the intent of an upload, before the provider is asked for one. `live` uploads are recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> stage is Writing && slot is Absent && live < MAX_LIVE_UPLOADS,
    out is Keep <==> stage is Writing && slot is Named,
))]
pub(super) fn admitting(stage: Stage, slot: Slot, live: usize) -> Ruling<(), ()> {
    match (stage, slot) {
        (Stage::Writing, Slot::Named) => Ruling::Keep,
        (Stage::Writing, Slot::Absent) if live < MAX_LIVE_UPLOADS => Ruling::Write(()),
        _ => Ruling::Refuse(()),
    }
}

/// Raises the custody of a recorded upload to `goal`. An allocation is recorded in a draining attempt too, because the
/// collection can end only what it finds. The right to send comes from a writing attempt alone, and its repeat is refused:
/// another caller may have it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> slot is Named && (stage is Writing || (stage is Draining && goal is Allocated)),
    out is Keep <==> slot is Reached && goal is Allocated && (stage is Writing || stage is Draining),
))]
pub(super) fn arming(stage: Stage, slot: Slot, goal: Custody) -> Ruling<(), ()> {
    match (stage, goal) {
        (Stage::Writing | Stage::Draining, Custody::Allocated) => match slot {
            Slot::Named => Ruling::Write(()),
            Slot::Reached => Ruling::Keep,
            Slot::Absent | Slot::Other => Ruling::Refuse(()),
        },
        (Stage::Writing, Custody::Unarmed | Custody::Attached) => match slot {
            Slot::Named => Ruling::Write(()),
            Slot::Absent | Slot::Reached | Slot::Other => Ruling::Refuse(()),
        },
        _ => Ruling::Refuse(()),
    }
}

/// Removes an upload whose end is proved, one of `live`. In a writing attempt only its writer has such a proof, and finds
/// its upload. In a closed one the writer and the collection may bring the same proof, and the second one finds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> slot is Named && (stage is Writing || stage is Draining || stage is Owing),
    out matches Ruling::Write(next) ==> (next is Finished <==> stage is Owing && live <= 1),
    out is Keep <==> stage is Finished || (slot is Absent && (stage is Draining || stage is Owing)),
))]
pub(super) fn settling(stage: Stage, slot: Slot, live: usize) -> Ruling<Next, ()> {
    match (stage, slot) {
        (Stage::Finished, _) | (Stage::Draining | Stage::Owing, Slot::Absent) => Ruling::Keep,
        (Stage::Owing, Slot::Named) if live <= 1 => Ruling::Write(Next::Finished),
        (Stage::Writing | Stage::Draining | Stage::Owing, Slot::Named) => Ruling::Write(Next::Unfinished),
        _ => Ruling::Refuse(()),
    }
}

/// The writer ends its attempt. It has settled every upload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> stage is Writing && live == 0,
    !(out is Keep),
))]
pub(super) fn finishing(stage: Stage, live: usize) -> Ruling<(), ()> {
    if matches!(stage, Stage::Writing) && live == 0 { Ruling::Write(()) } else { Ruling::Refuse(()) }
}

/// The writer gives its attempt up. What it recorded goes to the collection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match stage {
        Stage::Preparing => out is Refuse,
        Stage::Writing => out matches Ruling::Write(next) && (next is Finished <==> live == 0),
        Stage::Draining | Stage::Owing | Stage::Finished => out is Keep,
    },
))]
pub(super) fn aborting(stage: Stage, live: usize) -> Ruling<Next, ()> {
    match stage {
        Stage::Preparing => Ruling::Refuse(()),
        Stage::Writing => Ruling::Write(if live > 0 { Next::Unfinished } else { Next::Finished }),
        Stage::Draining | Stage::Owing | Stage::Finished => Ruling::Keep,
    }
}

/// The collection closes a writing attempt, once the keepers' time is certainly past the attempt's `deadline`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> stage is Writing && (deadline matches Some(deadline) && deadline < witnessed),
    out is Keep <==> stage is Draining || stage is Owing || stage is Finished,
))]
pub(super) fn expiring(stage: Stage, deadline: Option<i64>, witnessed: i64) -> Ruling<(), ()> {
    match (stage, deadline) {
        (Stage::Draining | Stage::Owing | Stage::Finished, _) => Ruling::Keep,
        (Stage::Writing, Some(deadline)) if witnessed > deadline => Ruling::Write(()),
        _ => Ruling::Refuse(()),
    }
}

/// Whether a closed attempt has to end the upload at the provider. An upload without recorded custody was never allowed to
/// send. Where the provider has one all the same, its writer or the provider ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(custody is Unarmed)))]
pub(super) fn owes(custody: Custody) -> bool {
    match custody {
        Custody::Unarmed => false,
        Custody::Allocated | Custody::Attached => true,
    }
}

/// Whether the attempt is logically closed under its durable authority fence (`Owing` or `Finished`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (stage is Owing || stage is Finished)))]
pub(super) fn is_logically_closed(stage: Stage) -> bool {
    match stage {
        Stage::Owing | Stage::Finished => true,
        Stage::Preparing | Stage::Writing | Stage::Draining => false,
    }
}

/// Whether admission or initial logical drain is still open (`Writing` or `Draining`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (stage is Writing || stage is Draining)))]
pub(super) fn has_open_writers(stage: Stage) -> bool {
    match stage {
        Stage::Writing | Stage::Draining => true,
        Stage::Preparing | Stage::Owing | Stage::Finished => false,
    }
}

/// Whether physical reclamation obligations remain (`Writing`, `Draining`, or `Owing`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (stage is Writing || stage is Draining || stage is Owing)))]
pub(super) fn has_physical_obligations(stage: Stage) -> bool {
    match stage {
        Stage::Writing | Stage::Draining | Stage::Owing => true,
        Stage::Preparing | Stage::Finished => false,
    }
}

/// Whether this attempt is open for active writes (`Writing`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (stage is Writing)))]
pub(super) fn is_writing(stage: Stage) -> bool {
    matches!(stage, Stage::Writing)
}

/// Whether a newly admitted upload carries the unarmed initial fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (custody is Unarmed)))]
pub(super) fn admits_initial_fence(custody: Custody) -> bool {
    matches!(custody, Custody::Unarmed)
}

/// The index of the upload behind `after`, or of the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ids@.len() > 0,
    ensures is_next_turn(ids@, after, out as int),
))]
fn next_turn(ids: &[u128], after: Option<u128>) -> usize {
    let mut turn: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < ids@.len(),
            turn <= ids@.len(),
            forall|k: int| 0 <= k < turn ==> !behind(after, #[trigger] ids@[k]),
        decreases ids@.len() - turn,
    ))]
    while turn < ids.len() {
        let had_its_turn = match after {
            Some(last) => ids[turn] <= last,
            None => false,
        };
        if !had_its_turn {
            return turn;
        }
        turn += 1;
    }
    0
}

/// Reserves the turn of one upload that a closed attempt owes, before the provider is asked. `ids` are the owed ones, and
/// `after` had the last turn. An attempt that owes nothing is finished.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match stage {
        Stage::Preparing | Stage::Writing => out is Refuse,
        Stage::Draining | Stage::Owing => match out {
            Ruling::Write(Some(turn)) => is_next_turn(ids@, after, turn as int),
            Ruling::Write(None) => ids@.len() == 0,
            Ruling::Keep | Ruling::Refuse(_) => false,
        },
        Stage::Finished => out is Keep,
    },
))]
#[allow(clippy::len_zero)]
pub(super) fn visiting(stage: Stage, ids: &[u128], after: Option<u128>) -> Ruling<Option<usize>, ()> {
    match stage {
        Stage::Preparing | Stage::Writing => Ruling::Refuse(()),
        Stage::Draining | Stage::Owing => Ruling::Write(if ids.len() > 0 { Some(next_turn(ids, after)) } else { None }),
        Stage::Finished => Ruling::Keep,
    }
}

/// Whether the provider's answer pays the debt of an upload. An answer about an allocation says nothing of bytes under way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (custody, evidence) {
    (Custody::Allocated, Evidence::Allocation { released }) => if released { out is Write } else { out is Keep },
    (Custody::Attached, Evidence::Transfer { settled }) => if settled { out is Write } else { out is Keep },
    _ => out is Refuse,
}))]
pub(super) fn paying(custody: Custody, evidence: Evidence) -> Ruling<(), ()> {
    match (custody, evidence) {
        (Custody::Allocated, Evidence::Allocation { released: true }) | (Custody::Attached, Evidence::Transfer { settled: true }) =>
            Ruling::Write(()),
        (Custody::Allocated, Evidence::Allocation { released: false }) | (Custody::Attached, Evidence::Transfer { settled: false }) =>
            Ruling::Keep,
        _ => Ruling::Refuse(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_visit_takes_the_owed_uploads_in_turn() {
        let ids = [3, 5, 9];
        let mut after = None;
        let mut turns = Vec::new();
        for _ in 0..4 {
            let Ruling::Write(Some(turn)) = visiting(Stage::Owing, &ids, after) else { panic!("an upload is owed") };
            turns.push(ids[turn]);
            after = Some(ids[turn]);
        }
        assert_eq!(turns, [3, 5, 9, 3]);
        assert!(matches!(visiting(Stage::Owing, &ids, Some(4)), Ruling::Write(Some(1))), "the last one was paid meanwhile");
        assert!(matches!(visiting(Stage::Draining, &[], None), Ruling::Write(None)));
        assert!(matches!(visiting(Stage::Writing, &ids, None), Ruling::Refuse(())));
    }

    #[test]
    fn an_attempt_expires_only_behind_its_deadline() {
        assert!(matches!(expiring(Stage::Writing, Some(50), 50), Ruling::Refuse(())));
        assert!(matches!(expiring(Stage::Writing, Some(50), 51), Ruling::Write(())));
        assert!(matches!(expiring(Stage::Preparing, None, 51), Ruling::Refuse(())));
    }
}
