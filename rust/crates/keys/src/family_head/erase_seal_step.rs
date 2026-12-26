//! Admission of append ranges, source proofs and erase effects at a family head.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: retired_floor
pub(super) enum Applied { Closed, Replay, Rebuild }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: retired_floor = RTDB.Erase.FamilyHead.appliedErase
pub(super) open spec fn applied_erase_spec(effect: bool, group: bool) -> Applied {
    if !effect { Applied::Closed } else if group { Applied::Replay } else { Applied::Rebuild }
}

pub open spec fn positioned(database: u128, position: u64) -> bool {
    position != 0 && database != 0
}

pub open spec fn interval(first: u64, end: u64) -> bool {
    end > first
}

pub open spec fn accepts_group(owner: bool, range: bool, finite: bool) -> bool {
    finite && range && owner
}

// lean-link: retired_floor = RTDB.Erase.FamilyHead.noSuccessorWork
pub open spec fn at_target(sources: usize, owed: bool) -> bool {
    !owed && sources == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position <= mark),
))]
// lean-link: retired_floor = RTDB.Erase.FamilyHead.eraseReached
pub(super) fn erase_reached(mark: u64, position: u64) -> bool {
    mark >= position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == applied_erase_spec(effect, group),
))]
pub(super) fn judge_applied(effect: bool, group: bool) -> Applied {
    match (effect, group) {
        (false, _) => Applied::Closed,
        (true, true) => Applied::Replay,
        (true, false) => Applied::Rebuild,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == positioned(database, position),
))]
pub(super) fn named_position(database: u128, position: u64) -> bool {
    database != 0 && position != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == interval(first, end),
))]
pub(super) fn nonempty_range(first: u64, end: u64) -> bool {
    first < end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts_group(owner, range, finite),
))]
pub(super) fn valid_group(owner: bool, range: bool, finite: bool) -> bool {
    owner && range && finite
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (positioned(database, position) && member),
))]
pub(super) fn source_proven(database: u128, position: u64, member: bool) -> bool {
    named_position(database, position) && member
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position > 0 && covered),
))]
pub(super) fn valid_erase(position: u64, covered: bool) -> bool {
    position != 0 && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at_target(sources, owed),
))]
pub(super) fn target_suffices(sources: usize, owed: bool) -> bool {
    sources == 0 && !owed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(super) fn register_sources(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if present { 1u8 } else { 0u8 },
))]
pub(super) fn erase_tag(present: bool) -> u8 {
    if present { 1 } else { 0 }
}
