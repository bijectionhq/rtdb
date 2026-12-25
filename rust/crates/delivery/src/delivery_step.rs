//! Pure decision steps for plaintext delivery deadlines and handoff checks.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Comparison of the optional wall-clock arms of two delivery deadlines.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WallComparison {
    Both { own_ge_other: bool },
    OwnNone,
    OwnSomeOtherNone,
}

/// Which wall-clock arm to retain when taking the earlier of two deadlines on shared clocks.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WallPick {
    BothMin,
    KeepOwn,
    KeepOther,
    Neither,
}

/// Whether `own`'s wall arm is at least as permissive as `other`'s.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match cmp {
        WallComparison::Both { own_ge_other } => own_ge_other,
        WallComparison::OwnNone => true,
        WallComparison::OwnSomeOtherNone => false,
    },
))]
pub(crate) fn wall_arm_covers(cmp: WallComparison) -> bool {
    match cmp {
        WallComparison::Both { own_ge_other } => own_ge_other,
        WallComparison::OwnNone => true,
        WallComparison::OwnSomeOtherNone => false,
    }
}

/// Whether one delivery deadline's upper cutoffs cover another's on every arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (shared_clocks && instant_ge && match wall {
        WallComparison::Both { own_ge_other } => own_ge_other,
        WallComparison::OwnNone => true,
        WallComparison::OwnSomeOtherNone => false,
    } && suspend_ge),
))]
pub(crate) fn deadline_covers(
    shared_clocks: bool,
    instant_ge: bool,
    wall: WallComparison,
    suspend_ge: bool,
) -> bool {
    shared_clocks && instant_ge && wall_arm_covers(wall) && suspend_ge
}

/// Selects how to merge optional wall arms when intersecting two deadlines on shared clocks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is BothMin <==> (own_has_wall && other_has_wall),
    out is KeepOwn <==> (own_has_wall && !other_has_wall),
    out is KeepOther <==> (!own_has_wall && other_has_wall),
    out is Neither <==> (!own_has_wall && !other_has_wall),
))]
pub(crate) fn earlier_wall_pick(own_has_wall: bool, other_has_wall: bool) -> WallPick {
    match (own_has_wall, other_has_wall) {
        (true, true) => WallPick::BothMin,
        (true, false) => WallPick::KeepOwn,
        (false, true) => WallPick::KeepOther,
        (false, false) => WallPick::Neither,
    }
}

/// Splits a remaining nanosecond count into `(seconds, subsec_nanos)` when representable as `Duration`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((secs, nanos)) ==> (nanos < 1_000_000_000u32
        && (secs as u128) * 1_000_000_000u128 + (nanos as u128) == left_ns),
    out is None <==> (left_ns / 1_000_000_000u128 > u64::MAX as u128),
))]
pub(crate) fn ns_to_duration_parts(left_ns: u128) -> Option<(u64, u32)> {
    let secs = left_ns / 1_000_000_000u128;
    if secs > u64::MAX as u128 {
        return None;
    }
    let nanos = (left_ns % 1_000_000_000u128) as u32;
    Some((secs as u64, nanos))
}

/// Without a representable suspend-counting cutoff, a sampled deadline starts closed immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_suspend))]
pub(crate) fn sampled_deadline_open(has_suspend: bool) -> bool {
    has_suspend
}

/// A delivery check passes only when both the read lease and the transport deadline remain live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (lease_ok && deadline_live)))]
pub(crate) fn delivery_check_ok(lease_ok: bool, deadline_live: bool) -> bool {
    lease_ok && deadline_live
}

/// A socket handoff check passes when no handoff is active, or when the active deadline and lease are both live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!active || (deadline_live && lease_ok)),
))]
pub(crate) fn handoff_check_ok(active: bool, deadline_live: bool, lease_ok: bool) -> bool {
    !active || (deadline_live && lease_ok)
}
