//! Comparison of a served head with a replay through the same log position.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Notice = (u64, Option<u64>);

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: replay_start = RTDB.System.Multi.PartialDrop.comparisonStart
pub(super) open spec fn floor_at(floor: u64, through: u64) -> u64 {
    if through < floor { through } else { floor }
}

// lean-link: replay_start = RTDB.System.Multi.PartialDrop.comparisonFailure
pub(super) open spec fn replay_failure_spec<E>(collected: bool, failure: E) -> Result<(), E> {
    if !collected { Err(failure) } else { Ok(()) }
}

pub(super) open spec fn disagrees(own: Option<Notice>, other: Option<Notice>) -> bool {
    own is Some && other is Some && own != other
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == floor_at(floor, through),
))]
pub(super) fn replay_start(floor: u64, through: u64) -> u64 {
    if floor < through { floor } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> own != replay,
))]
pub(super) fn end_differs(own: u64, replay: u64) -> bool {
    own != replay
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> applied != restored,
))]
pub(super) fn version_differs(applied: u64, restored: u64) -> bool {
    applied != restored
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> own != other,
))]
pub(super) fn prior_differs(own: Option<u64>, other: Option<u64>) -> bool {
    match (own, other) {
        (Some(a), Some(b)) => a != b,
        (None, None) => false,
        (Some(_), None) | (None, Some(_)) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> own != other,
))]
pub(super) fn notice_differs(own: Notice, other: Notice) -> bool {
    own.0 != other.0 || prior_differs(own.1, other.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> disagrees(own, other),
        out matches Some(pair) ==> own == Some(pair.0) && other == Some(pair.1),
))]
pub(super) fn conflict(own: Option<Notice>, other: Option<Notice>) -> Option<(Notice, Notice)> {
    match (own, other) {
        (Some(a), Some(b)) => if notice_differs(a, b) { Some((a, b)) } else { None },
        (None, _) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (own.0 != replay.0),
        out.1 == (own.1 != replay.1),
        out.2 == !same_erases,
))]
pub(super) fn head_differences(own: (u64, u64), replay: (u64, u64), same_erases: bool) -> (bool, bool, bool) {
    (end_differs(own.0, replay.0), version_differs(own.1, replay.1), !same_erases)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replay_failure_spec(collected, failure),
))]
pub(super) fn replay_failure<E>(collected: bool, failure: E) -> Result<(), E> {
    if collected { Ok(()) } else { Err(failure) }
}
