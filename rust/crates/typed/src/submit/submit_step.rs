//! Pure submission admission, scoping, sweep, guard and refusal decisions.
//!
//! Verified in the `typed_engine_steps` Verus area.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// Which branch a submission site names, if any.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum SiteKind {
    Condition,
    Primary,
    Alternative,
}

/// Which execution arm a refusal or guard belongs to.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum ArmKind {
    Primary,
    Alternative,
}

/// Valid-time coverage of a whole-row delete.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum DeleteCoverage {
    FromCommit,
    All,
}

/// Whether a scoped unique address is well-formed: internal `sys` schema, non-empty index name,
/// and non-empty scope bounded by `max_key_bytes`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (is_sys_schema && index_len > 0 && scope_len > 0 && scope_len <= max_key_bytes),
))]
pub(super) fn valid_scoped_address(
    is_sys_schema: bool,
    index_len: usize,
    scope_len: usize,
    max_key_bytes: usize,
) -> bool {
    is_sys_schema && index_len > 0 && scope_len > 0 && scope_len <= max_key_bytes
}

/// Whether a held `ScopedUnique` header is admissible before inspecting individual tuples.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (address_valid && held_through > 0 && tuples_len > 0),
))]
pub(super) fn valid_scoped_header(address_valid: bool, held_through: u64, tuples_len: usize) -> bool {
    address_valid && held_through > 0 && tuples_len > 0
}

/// Whether a predecessor `ScopedHolder` carries a valid bounded id and nonzero position.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (id_len > 0 && id_len <= max_key_bytes && position > 0),
))]
pub(super) fn valid_scoped_holder(id_len: usize, max_key_bytes: usize, position: u64) -> bool {
    id_len > 0 && id_len <= max_key_bytes && position > 0
}

/// Whether a `ScopedFinalHolder` carries a valid bounded id.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (id_len > 0 && id_len <= max_key_bytes),
))]
pub(super) fn valid_scoped_final_holder(id_len: usize, max_key_bytes: usize) -> bool {
    id_len > 0 && id_len <= max_key_bytes
}

/// Whether a `ScopedTuple`'s values and ascending holder lists are well-formed.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (values_len > 0 && holders_ascend && holders_valid && finals_ascend && finals_valid),
))]
pub(super) fn valid_scoped_tuple(
    values_len: usize,
    holders_ascend: bool,
    holders_valid: bool,
    finals_ascend: bool,
    finals_valid: bool,
) -> bool {
    values_len > 0 && holders_ascend && holders_valid && finals_ascend && finals_valid
}

/// Whether a split `(place, id)` sweep key has non-empty parts within `max_key_bytes`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (place_len > 0 && place_len <= max_key_bytes && id_len > 0 && id_len <= max_key_bytes),
))]
pub(super) fn valid_sweep_key_parts(place_len: usize, id_len: usize, max_key_bytes: usize) -> bool {
    place_len > 0 && place_len <= max_key_bytes && id_len > 0 && id_len <= max_key_bytes
}

/// Whether a canonical sweep or reclaim page submission is admissible.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (alone && filled && ascends && all_valid),
))]
pub(super) fn admits_canonical_page(alone: bool, filled: bool, ascends: bool, all_valid: bool) -> bool {
    alone && filled && ascends && all_valid
}

/// Whether a bound-seed page is well-formed within `max_keys`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (keys_len <= max_keys && bounds_non_empty && lies_between),
))]
pub(super) fn valid_seed_page(keys_len: usize, max_keys: usize, bounds_non_empty: bool, lies_between: bool) -> bool {
    keys_len <= max_keys && bounds_non_empty && lies_between
}

/// Whether a fence lineage declaration matches the presence of fence writes in the submission.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (has_lineage == has_fence_writes),
))]
pub(super) fn fence_lineage_matches(has_lineage: bool, has_fence_writes: bool) -> bool {
    has_lineage == has_fence_writes
}

/// Whether a submission contains only fence writes with no guards or alternative branch.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (guards_len == 0 && !has_alternative && ops_len > 0 && all_fence),
))]
pub(super) fn is_fence_only(
    guards_len: usize,
    has_alternative: bool,
    ops_len: usize,
    all_fence: bool,
) -> bool {
    guards_len == 0 && !has_alternative && ops_len > 0 && all_fence
}

/// Saturating scheduling record estimate across guards, condition entries and operations.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out >= guards,
        out >= condition,
        out >= ops,
        guards as int + condition as int + ops as int <= usize::MAX as int
            ==> out as int == guards as int + condition as int + ops as int,
        guards as int + condition as int + ops as int > usize::MAX as int
            ==> out == usize::MAX,
))]
pub(super) fn decision_record_total(guards: usize, condition: usize, ops: usize) -> usize {
    let first = if guards <= usize::MAX - condition { guards + condition } else { usize::MAX };
    if first <= usize::MAX - ops { first + ops } else { usize::MAX }
}

/// Maps a refusal site to the mutation branch it attributes a denial to, if any.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        site is Primary ==> out == Some(ArmKind::Primary),
        site is Alternative ==> out == Some(ArmKind::Alternative),
        site is Condition ==> out is None,
))]
pub(super) fn denial_branch(site: SiteKind) -> Option<ArmKind> {
    match site {
        SiteKind::Primary => Some(ArmKind::Primary),
        SiteKind::Alternative => Some(ArmKind::Alternative),
        SiteKind::Condition => None,
    }
}

/// Valid-time coverage of a whole-row delete based on whether the table tracks valid time.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        valid_time ==> out is FromCommit,
        !valid_time ==> out is All,
))]
pub(super) fn delete_coverage(valid_time: bool) -> DeleteCoverage {
    if valid_time { DeleteCoverage::FromCommit } else { DeleteCoverage::All }
}

/// Whether an actor identity is required for this submission.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (has_fence_lineage || adds_owner_counters),
))]
pub(super) fn requires_actor(has_fence_lineage: bool, adds_owner_counters: bool) -> bool {
    has_fence_lineage || adds_owner_counters
}

/// Whether a stage-expiry submission is alone and matches the perpetual retry key's stamp.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (alone && stamp_matches),
))]
pub(super) fn admits_stage_expiry(alone: bool, stamp_matches: bool) -> bool {
    alone && stamp_matches
}
