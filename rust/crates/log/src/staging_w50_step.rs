//! Admission at the mark, staged write and publication boundaries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Resume {
    Corrupt,
    Busy,
    Pending,
}

pub(super) enum Write {
    Malformed,
    Busy,
    Lost,
    Install,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn can_publish(same_log: bool, selected: bool, parked: bool) -> bool {
    same_log && selected && parked
}

pub(super) open spec fn write_for(same_log: bool, fresh: bool, successor: bool) -> Write {
    if !same_log { Write::Malformed }
    else if !fresh { Write::Busy }
    else if !successor { Write::Lost }
    else { Write::Install }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Corrupt) <==> matches_retry.is_none(),
        (out is Busy) <==> matches_retry == Some(false),
        (out is Pending) <==> matches_retry == Some(true),
))]
pub(super) fn resume(matches_retry: Option<bool>) -> Resume {
    match matches_retry {
        None => Resume::Corrupt,
        Some(false) => Resume::Busy,
        Some(true) => Resume::Pending,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if can_publish(same_log, selected, cuts.is_some()) { cuts } else { None },
))]
pub(super) fn publication<T>(same_log: bool, selected: bool, cuts: Option<T>) -> Option<T> {
    if same_log && selected { cuts } else { None }
}

/// Only an open stage with a readable mark owned by this turn may be edited.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owned == Some(true) && !closed),
))]
pub(super) fn stage_edit_step(owned: Option<bool>, closed: bool) -> bool {
    match owned {
        Some(true) => !closed,
        Some(false) | None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == write_for(same_log, fresh, successor),
))]
pub(super) fn staged_write(same_log: bool, fresh: bool, successor: bool) -> Write {
    if !same_log { return Write::Malformed; }
    if !fresh { return Write::Busy; }
    if successor { Write::Install } else { Write::Lost }
}
