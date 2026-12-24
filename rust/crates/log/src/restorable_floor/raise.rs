//! Whether the restorable floor may rise over the head that a raise finds.
//!
//! A raised floor lets collection drop the prefix below it. So the image of a parked head must reach the floor's own log
//! position, no reserved deadline group may lie at or below that position, and the raise must still speak for the
//! authority that checked the holds.
//!
//! `verification/verus/floor_raise` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The head that a raise finds, as the raise judges it. Positions are log positions, floors are versions.
#[derive(Clone, Copy)]
// lean-link: floor_raise
pub(super) struct Found {
    pub floor: u64,
    pub ended: bool,
    /// The writer whose holds the raise checked still writes this head.
    pub same_authority: bool,
    /// That writer's own head was parked, and nothing was written between.
    pub directly_parked: bool,
    /// How far the image of a parked head reaches.
    pub image_through: Option<u64>,
}

#[derive(Clone, Copy)]
pub(super) enum Raise {
    /// The head has this floor or a higher one.
    Reached,
    Ended,
    /// Another writer can have admitted a hold.
    Moved,
    /// The parked image ends below the floor's position.
    Uncovered,
    /// The floor may rise, unless a reserved group holds it.
    Open,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The floor may rise to `target`, whose frame is at `position`.
// lean-link: floor_raise = RTDB.Serve.RestorableFloor.raiseAnnex
pub(super) open spec fn may_raise(found: Found, target: u64, position: u64) -> bool {
    found.floor < target && !found.ended && (found.same_authority || found.directly_parked)
        && match found.image_through {
            Some(through) => position <= through,
            None => true,
        }
}

}

/// Whether the head `sealed` is the seal written over exactly the head `observed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (observed + 1 == sealed)))]
pub(super) fn sealed_over(observed: u64, sealed: u64) -> bool { observed < sealed && sealed - observed == 1 }

/// Judges a raise of the floor to `target`, whose frame is at the log position `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Raise::Reached => target <= found.floor,
        Raise::Ended => found.floor < target && found.ended,
        Raise::Moved => found.floor < target && !found.ended && !found.same_authority && !found.directly_parked,
        Raise::Uncovered => found.floor < target && !found.ended && (found.same_authority || found.directly_parked)
            && found.image_through is Some && found.image_through->Some_0 < at,
        Raise::Open => may_raise(found, target, at),
    },
))]
pub(super) fn judge(found: Found, target: u64, at: u64) -> Raise {
    if found.floor >= target { return Raise::Reached; }
    if found.ended { return Raise::Ended; }
    if !found.same_authority && !found.directly_parked { return Raise::Moved; }
    match found.image_through {
        Some(through) if through < at => Raise::Uncovered,
        _ => Raise::Open,
    }
}

/// Whether the group reserved at `reserved` keeps the floor below `at`. Its outcome is not decided, and only the log says it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reserved is Some && reserved->Some_0 <= at,
))]
pub(super) fn held_by(reserved: Option<u64>, at: u64) -> bool {
    match reserved {
        Some(reserved) => reserved <= at,
        None => false,
    }
}

/// What one write of a serving head's annex does.
#[derive(Clone, Copy)]
pub(super) enum HotEdit {
    /// The floor stands and there is nothing to trim.
    Nothing,
    /// A reserved group holds the floor.
    Held,
    /// The trim was prepared over another annex, or a group is reserved.
    Moved,
    Write { raises: bool },
}

/// Judges the one write of a serving head that raises the floor to `target`, at the log position `at`, and lands a prepared
/// trim. `trim` says of that trim, if there is one, whether the annex is the one it was prepared over and has no reserved
/// group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let held = floor < target && reserved is Some && reserved->Some_0 <= at;
        match out {
            HotEdit::Nothing => target <= floor && trim is None,
            HotEdit::Held => held,
            HotEdit::Moved => !held && trim == Some(false),
            HotEdit::Write { raises } => !held && trim != Some(false) && raises == (floor < target) && (raises || trim is Some),
        }
    }),
))]
pub(super) fn judge_hot(floor: u64, target: u64, reserved: Option<u64>, at: u64, trim: Option<bool>) -> HotEdit {
    let raises = floor < target;
    if raises && held_by(reserved, at) { return HotEdit::Held; }
    match trim {
        Some(false) => HotEdit::Moved,
        Some(true) => HotEdit::Write { raises },
        None => if raises { HotEdit::Write { raises } } else { HotEdit::Nothing },
    }
}
