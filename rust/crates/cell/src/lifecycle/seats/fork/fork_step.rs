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

/// Pure tag mirroring `ForkDisposition` states inspected during head adoption.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkDispositionTag {
    Open,
    Closed,
}

/// Pure tag mirroring `ForkCut` variants.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkCutTag {
    Head,
    Exact,
    DeclaredLoss,
}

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

/// Whether a fork disposition is already closed and refuses head adoption.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (disposition is Closed),
))]
pub fn adopt_disposition_closed(disposition: ForkDispositionTag) -> bool {
    match disposition {
        ForkDispositionTag::Closed => true,
        ForkDispositionTag::Open => false,
    }
}

/// Whether an adopted child head is already `Head::End` and thus refuses the claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_end_head,
))]
pub fn adopted_head_is_ended(is_end_head: bool) -> bool {
    is_end_head
}

/// Whether a stored `ColdRoot::Fork`'s `ForkCut` matches the prepared fork's requested cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (cut_kind is Head) ==> (out <==> (image_at == asked_pos && (asked_time is None))),
        (cut_kind is Exact) ==> (out <==> (exact_pos == asked_pos && asked_time == Some(exact_time))),
        (cut_kind is DeclaredLoss) ==> !out,
))]
pub fn prepared_fork_cut_matches(
    cut_kind: ForkCutTag,
    image_at: u64,
    exact_pos: u64,
    exact_time: i64,
    asked_pos: u64,
    asked_time: Option<i64>,
) -> bool {
    match cut_kind {
        ForkCutTag::Head => image_at == asked_pos && asked_time.is_none(),
        ForkCutTag::Exact => exact_pos == asked_pos && asked_time == Some(exact_time),
        ForkCutTag::DeclaredLoss => false,
    }
}

/// Whether an existing staged fork birth image matches every field of a `PreparedFork` replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_parent && window_ok && same_edep && same_terms
            && unfiltered && cut_matches && is_fork_basis),
))]
pub fn prepared_fork_image_matches(
    same_parent: bool,
    window_ok: bool,
    same_edep: bool,
    same_terms: bool,
    unfiltered: bool,
    cut_matches: bool,
    is_fork_basis: bool,
) -> bool {
    same_parent && window_ok && same_edep && same_terms && unfiltered && cut_matches && is_fork_basis
}

/// Whether a staged filtered fork image matches parent, terms, filtered metadata, and filter predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_parent && same_terms && filtered_meta_ok && filter_matches),
))]
pub fn prepared_filtered_image_matches(
    same_parent: bool,
    same_terms: bool,
    filtered_meta_ok: bool,
    filter_matches: bool,
) -> bool {
    same_parent && same_terms && filtered_meta_ok && filter_matches
}

/// Whether a published fork birth branch record matches the requested parent, cut, terms, and filter presence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_terms && same_parent && same_pos && same_time && same_filter_presence),
))]
pub fn published_fork_branch_matches(
    same_terms: bool,
    same_parent: bool,
    same_pos: bool,
    same_time: bool,
    same_filter_presence: bool,
) -> bool {
    same_terms && same_parent && same_pos && same_time && same_filter_presence
}

/// Whether a cold `ForkCut::Exact` root matches an unfiltered existing fork replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_parent && same_terms && same_pos && same_time && unfiltered),
))]
pub fn cold_fork_exact_matches(
    same_parent: bool,
    same_terms: bool,
    same_pos: bool,
    same_time: bool,
    unfiltered: bool,
) -> bool {
    same_parent && same_terms && same_pos && same_time && unfiltered
}

/// Whether a lineage `ChildBirth::Forked` entry matches the requested cut position and optional time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_forked && at == cut_pos && (!has_as_of || as_of_matches)),
))]
pub fn lineage_child_birth_matches(
    is_forked: bool,
    at: u64,
    cut_pos: u64,
    has_as_of: bool,
    as_of_matches: bool,
) -> bool {
    is_forked && at == cut_pos && (!has_as_of || as_of_matches)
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
