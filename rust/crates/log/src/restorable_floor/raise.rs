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

/// A scoped writer can roll heads within one epoch.
/// Without a scoped register only the original head or an annex-only edit preserves the check.
#[derive(Clone, Copy)]
pub(super) enum Authority {
    Scoped { checked_epoch: u64, writer_epoch: u64 },
    Unscoped { checked_version: u64, version: u64, annex_only: bool },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match authority {
        Authority::Scoped { checked_epoch, writer_epoch } => writer_epoch == checked_epoch,
        Authority::Unscoped { checked_version, version, annex_only } => version == checked_version || annex_only,
    },
))]
pub(super) fn same_authority(authority: Authority) -> bool {
    match authority {
        Authority::Scoped { checked_epoch, writer_epoch } => checked_epoch == writer_epoch,
        Authority::Unscoped { checked_version, version, annex_only } => annex_only || version == checked_version,
    }
}

/// A trim replaces slots from one precise annex and must not overwrite an append in flight.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version == prepared && !pending),
))]
// lean-link: floor_raise = RTDB.Serve.RestorableFloor.trimReady
pub(super) fn trim_ready(version: u64, prepared: u64, pending: bool) -> bool {
    !pending && prepared == version
}

/// A competing raise can satisfy this request, including exactly at the requested floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (target <= stored),
))]
// lean-link: floor_raise = RTDB.Serve.RestorableFloor.floorReached
pub(super) fn reached(stored: u64, target: u64) -> bool {
    stored >= target
}

/// Whether the head `sealed` is the seal written over exactly the head `observed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (observed + 1 == sealed)))]
pub(super) fn sealed_over(observed: u64, sealed: u64) -> bool { observed < sealed && sealed - observed == 1 }

/// Only a hot head parked by its very next seal can bypass a changed epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (was_hot && image_through is Some && observed + 1 == last_seal),
))]
pub(super) fn direct_park(was_hot: bool, image_through: Option<u64>, observed: u64, last_seal: u64) -> bool {
    was_hot && image_through.is_some() && sealed_over(observed, last_seal)
}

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
    if reached(found.floor, target) { return Raise::Reached; }
    if found.ended { return Raise::Ended; }
    if !found.same_authority && !found.directly_parked { return Raise::Moved; }
    match found.image_through {
        Some(through) if through < at => Raise::Uncovered,
        _ => Raise::Open,
    }
}

/// Whether the group reserved at `reserved` keeps the floor below `at`. Its outcome is not decided, and only the log says it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reserved {
        Some(group) => group <= at,
        None => false,
    },
))]
// lean-link: floor_raise = RTDB.Serve.RestorableFloor.deadlineBlocks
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

/// Keep the cut and its archive position together even when only the deadline directory changes.
/// The directory itself may be empty, so a staged removal differs from leaving it untouched.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if raises { proposed.0 } else { current.0 },
        out.1 == if raises { Some(proposed.1) } else { current.1 },
        out.2 == match trim { Some(to) => to, None => slots },
))]
pub(super) fn hot_fields<F, A, S>(
    raises: bool, current: (F, Option<A>), proposed: (F, A), slots: S, trim: Option<S>,
) -> (F, Option<A>, S) {
    let (candidate, at) = proposed;
    let (floor, archive) = if raises { (candidate, Some(at)) } else { current };
    let directory = match trim { Some(to) => to, None => slots };
    (floor, archive, directory)
}
