//! Which positions a local writer signs, what the seal of a frame states, and when a receipt agrees with its entry.
//!
//! `verification/verus/w33_c04_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first byte of a seal: a commit, a restore whose cap has a time, or a restore to a cap without one.
pub open spec fn kind_of(marker: bool, timed: bool) -> u8 {
    if !marker { 0 } else if timed { 1 } else { 2 }
}

/// The reading of the cap that a restore states. A cap without a time may state no other number than zero.
pub open spec fn cap_of(kind: u8, stamp: i64) -> Option<Option<i64>> {
    if kind == 1 { Some(Some(stamp)) } else if kind == 2 && stamp == 0 { Some(None) } else { None }
}

pub open spec fn stated_as(time: Option<i64>) -> i64 {
    match time { Some(at) => at, None => 0 }
}

pub open spec fn flag_of(timed: bool) -> u8 {
    if timed { 1 } else { 0 }
}

/// The position lies on this database's own line, which begins at `first`.
pub open spec fn on_line(first: Option<u64>, position: u64) -> bool {
    first matches Some(at) && at <= position
}

pub open spec fn signable(first: Option<u64>, head: u64, position: u64) -> bool {
    0 < position <= head && on_line(first, position)
}

}

/// Whether a seal is that of an ordinary commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> kind == kind_of(false, false)))]
pub(super) fn is_commit(kind: u8) -> bool {
    kind == 0
}

/// The kind of a seal. `timed` says whether the cap of a restore has a time; a commit always has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind_of(marker, timed)))]
pub(super) fn seal_kind(marker: bool, timed: bool) -> u8 {
    if !marker {
        0
    } else if timed {
        1
    } else {
        2
    }
}

/// The reading of the cap that a restore's seal states, or `None` where the seal is none of a restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cap_of(kind, stamp)))]
pub(super) fn cap_reading(kind: u8, stamp: i64) -> Option<Option<i64>> {
    if kind == 1 {
        Some(Some(stamp))
    } else if kind == 2 && stamp == 0 {
        Some(None)
    } else {
        None
    }
}

/// Whether a seal can be one at all: no frame stands at position zero, and an Ed25519 signature has 64 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position != 0 && signature == 64))]
pub(super) fn is_sealed(position: u64, signature: usize) -> bool {
    position > 0 && signature == 64
}

/// The number that stands for a time in signed bytes. [`time_flag`] tells an absent time from time zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stated_as(time)))]
pub(super) fn stated_time(time: Option<i64>) -> i64 {
    match time {
        Some(at) => at,
        None => 0,
    }
}

/// The byte that says whether a time is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == flag_of(timed)))]
pub(super) fn time_flag(timed: bool) -> u8 {
    if timed { 1 } else { 0 }
}

/// Whether this database's own line has come to `position`. Before `first`, the decisions are those of its ancestors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> on_line(first, position)))]
pub(super) fn is_on_line(first: Option<u64>, position: u64) -> bool {
    match first {
        Some(at) => at <= position,
        None => false,
    }
}

/// Whether a frame of this writer can stand at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position > 0 && on_line(first, position)))]
pub(super) fn is_framed(first: Option<u64>, position: u64) -> bool {
    position > 0 && is_on_line(first, position)
}

/// Whether a restore of this writer can stand at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> on_line(first, position) && position <= head))]
pub(super) fn is_reached(first: Option<u64>, head: u64, position: u64) -> bool {
    position <= head && is_on_line(first, position)
}

/// Whether the writer may sign `position`: its own, decided, and never an inherited one or a gap of its birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> signable(first, head, position)))]
pub(super) fn is_signable(first: Option<u64>, head: u64, position: u64) -> bool {
    is_framed(first, position) && position <= head
}

/// Whether the entry of a decision is retained, so that its frame comes from there and not from its receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor <= position))]
pub(super) fn is_retained(floor: u64, position: u64) -> bool {
    position >= floor
}

/// Whether the head that a receipt records can be one of this image. An inherited one was checked with its writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> timed && (local ==> recorded)))]
pub(super) fn head_stands(timed: bool, local: bool, recorded: bool) -> bool {
    timed && (!local || recorded)
}

/// Whether a receipt tells the same decision as the entry at its position. `committed` compares the commitment with the
/// digest of this writer, and is `None` for a decision that it did not make.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_time && committed != Some(false)))]
pub(super) fn entry_agrees(same_time: bool, committed: Option<bool>) -> bool {
    match committed {
        Some(same) => same_time && same,
        None => same_time,
    }
}

/// Whether this writer attests a purge: one of its own database, whose evidence is that of a store in memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> own && volatile))]
pub(super) fn attests_purge(own: bool, volatile: bool) -> bool {
    own && volatile
}

/// Resolve a cut to the local decision that can witness it. Zero denotes
/// genesis. A fork may have skipped every position up to its parent's root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(0u64)) <==> (at == 0 && birth == 0),
    at == birth && at != 0 ==> (
        out.is_some() <==> (first matches Some(pos) && at < pos && pos <= head)),
    at == birth && at != 0 && out.is_some() ==> first == out,
    at != birth && at != 0 ==> ((out == Some(at)) <==> (birth < at && signable(first, head, at))),
    at != birth && out.is_some() ==> out == Some(at),
))]
pub(super) fn witness(at: u64, birth: u64, first: Option<u64>, head: u64) -> Option<u64> {
    if at == 0 {
        return if birth == 0 { Some(0) } else { None };
    }
    if at == birth {
        return match first {
            Some(pos) if at < pos && pos <= head => Some(pos),
            _ => None,
        };
    }
    if birth < at && is_signable(first, head, at) { Some(at) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn birth_skips_inherited_positions_and_never_wraps() {
    assert_eq!(witness(0, 0, None, 0), Some(0));
    assert_eq!(witness(0, 5, Some(14), 14), None);
    assert_eq!(witness(5, 5, Some(14), 14), Some(14));
    assert_eq!(witness(5, 5, Some(5), 14), None);
    assert_eq!(witness(6, 5, Some(14), 14), None);
    assert_eq!(witness(15, 5, Some(14), 14), None);
    assert_eq!(witness(u64::MAX - 1, u64::MAX - 1, Some(u64::MAX), u64::MAX), Some(u64::MAX));
    assert_eq!(witness(u64::MAX, u64::MAX, None, u64::MAX), None);
    assert_eq!(witness(u64::MAX, 5, Some(6), u64::MAX), Some(u64::MAX));
}
