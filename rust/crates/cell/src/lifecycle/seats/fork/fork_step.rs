//! Pure verified decision steps and state machines for `rtdb-cell::lifecycle::seats::fork`.
//!
//! Covers keeper-anchored cleanup and fork-edge deadlines, non-negative wall clamping,
//! move-fence cut frontier admission, fixed-parent head selection, closed fork-disposition
//! and ended-head adoption guards, prepared fork cut/image/filtered matching, existing fork
//! replay matching (published, cold, and lineage), and fork-reader mode selection.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Reader mode selected by `open_fork_reader` from the observed parent head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkReaderMode {
    SealedEnd,
    EndedMember,
    ActiveOrCold,
}

/// Clamps wall clock to keeper upper bound and adds `bound_ms` with saturation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bound_ms >= 0i64,
    ensures
        wall_ms <= hi_ms ==> (
            (wall_ms as int + bound_ms as int <= i64::MAX as int ==> out as int == wall_ms as int + bound_ms as int)
            && (wall_ms as int + bound_ms as int > i64::MAX as int ==> out == i64::MAX)
        ),
        wall_ms > hi_ms ==> (
            (hi_ms as int + bound_ms as int <= i64::MAX as int ==> out as int == hi_ms as int + bound_ms as int)
            && (hi_ms as int + bound_ms as int > i64::MAX as int ==> out == i64::MAX)
        ),
))]
pub fn cleanup_deadline_ms(wall_ms: i64, hi_ms: i64, bound_ms: i64) -> i64 {
    let base = if wall_ms <= hi_ms { wall_ms } else { hi_ms };
    if base > i64::MAX - bound_ms {
        i64::MAX
    } else {
        base + bound_ms
    }
}

/// Keeper-time fork-edge expiry (`hi_micros + bound_micros`, saturating at `i64::MAX`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bound_micros >= 0i64,
    ensures
        hi_micros as int + bound_micros as int <= i64::MAX as int ==> out as int == hi_micros as int + bound_micros as int,
        hi_micros as int + bound_micros as int > i64::MAX as int ==> out == i64::MAX,
))]
pub fn fork_edge_expires_at(hi_micros: i64, bound_micros: i64) -> i64 {
    if hi_micros > i64::MAX - bound_micros {
        i64::MAX
    } else {
        hi_micros + bound_micros
    }
}

/// Clamps a signed host wall-clock millisecond sample to be non-negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0i64,
        raw_ms >= 0i64 ==> out == raw_ms,
        raw_ms < 0i64 ==> out == 0i64,
))]
pub fn non_negative_wall_ms(raw_ms: i64) -> i64 {
    if raw_ms < 0 {
        0
    } else {
        raw_ms
    }
}

/// Effective cut frontier on a moving parent: max of applied version and inherited birth version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= applied_version,
        inherited_version matches Some(inh) ==> (out >= inh
            && (applied_version >= inh ==> out == applied_version)
            && (applied_version < inh ==> out == inh)),
        inherited_version is None ==> out == applied_version,
))]
pub fn move_fence_cut_frontier(applied_version: u64, inherited_version: Option<u64>) -> u64 {
    match inherited_version {
        Some(inh) => {
            if applied_version >= inh {
                applied_version
            } else {
                inh
            }
        }
        None => applied_version,
    }
}

/// Whether a fork cut `version` is within a moving parent's durable frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> version <= frontier,
))]
pub fn move_fence_cut_admitted(version: u64, frontier: u64) -> bool {
    version <= frontier
}

/// Whether fork image creation must read from the observed fixed parent head (moving or ended).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (moving || is_ended),
))]
pub fn fork_parent_uses_fixed_head(moving: bool, is_ended: bool) -> bool {
    moving || is_ended
}

/// Selects the reader constructor for `open_fork_reader` based on whether the head is ended and carries a root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (is_end && end_has_root) ==> (out is SealedEnd),
        (is_end && !end_has_root) ==> (out is EndedMember),
        !is_end ==> (out is ActiveOrCold),
))]
pub fn fork_reader_mode(is_end: bool, end_has_root: bool) -> ForkReaderMode {
    if is_end {
        if end_has_root {
            ForkReaderMode::SealedEnd
        } else {
            ForkReaderMode::EndedMember
        }
    } else {
        ForkReaderMode::ActiveOrCold
    }
}
