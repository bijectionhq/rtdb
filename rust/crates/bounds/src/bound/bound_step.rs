//! Pure verified decision steps for `bound.rs`.
//!
//! Covers parent-row mode decoding and disjointness, credit magnitude limits, ledger
//! end-key layout validation, and seed-row coverage and decoding.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Generation prefix byte length in a bound identity (`bound::GENERATION_PREFIX`).
pub const GENERATION_PREFIX_LEN: usize = 32;
/// Parent and block bound-identity byte length.
pub const BOUND_ID_LEN: usize = 48;
/// Timeline node identity byte length (48-byte bound id + 9-byte place).
pub const TIME_ID_LEN: usize = 57;
/// Maximum legal owner credit magnitude (`i64::MIN.unsigned_abs()`).
pub const MAX_CREDIT_MAGNITUDE: u64 = 9_223_372_036_854_775_808;

/// Pure tag for `ledger::Mode` wire values.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParentModeTag {
    Lending,
    Exact,
}

/// Pure tag for the five intrinsic bound ledger tables.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LedgerTableKind {
    Parents,
    Blocks,
    Times,
    EndsOrSeeds,
}

/// Decodes a stored parent-row mode integer (`0 = Lending`, `1 = Exact`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        raw == 0i64 <==> out == Some(ParentModeTag::Lending),
        raw == 1i64 <==> out == Some(ParentModeTag::Exact),
        (raw != 0i64 && raw != 1i64) <==> out is None,
))]
pub fn parent_mode_from_i64(raw: i64) -> Option<ParentModeTag> {
    match raw {
        0 => Some(ParentModeTag::Lending),
        1 => Some(ParentModeTag::Exact),
        _ => None,
    }
}

/// Encodes a `ParentModeTag` into its stored `i64` representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        mode is Lending ==> out == 0i64,
        mode is Exact ==> out == 1i64,
))]
pub fn parent_mode_to_i64(mode: ParentModeTag) -> i64 {
    match mode {
        ParentModeTag::Lending => 0,
        ParentModeTag::Exact => 1,
    }
}

/// Checks that in `Exact` mode no owner holds both a credit and an outstanding block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(mode is Exact && has_credit_block_overlap),
))]
pub fn parent_exact_disjoint_ok(mode: ParentModeTag, has_credit_block_overlap: bool) -> bool {
    match mode {
        ParentModeTag::Exact => !has_credit_block_overlap,
        ParentModeTag::Lending => true,
    }
}

/// Checks whether a stored owner credit fits within `i64::MIN.unsigned_abs()`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> credit <= MAX_CREDIT_MAGNITUDE,
))]
pub fn parent_credit_within_limit(credit: u64) -> bool {
    credit <= MAX_CREDIT_MAGNITUDE
}

/// Expected identity byte length for a ledger table row in `bound::end_key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        kind is Parents ==> out == BOUND_ID_LEN,
        kind is Blocks ==> out == BOUND_ID_LEN,
        kind is Times ==> out == TIME_ID_LEN,
        kind is EndsOrSeeds ==> out == GENERATION_PREFIX_LEN,
        out >= GENERATION_PREFIX_LEN,
))]
pub fn ledger_end_key_length(kind: LedgerTableKind) -> usize {
    match kind {
        LedgerTableKind::Parents => BOUND_ID_LEN,
        LedgerTableKind::Blocks => BOUND_ID_LEN,
        LedgerTableKind::Times => TIME_ID_LEN,
        LedgerTableKind::EndsOrSeeds => GENERATION_PREFIX_LEN,
    }
}

/// Checks whether a ledger row's place and id length match its table's key layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            match kind {
                LedgerTableKind::Blocks => place_len == 8usize && id_len == BOUND_ID_LEN,
                LedgerTableKind::Parents => is_bound_place && id_len == BOUND_ID_LEN,
                LedgerTableKind::Times => is_bound_place && id_len == TIME_ID_LEN,
                LedgerTableKind::EndsOrSeeds => is_bound_place && id_len == GENERATION_PREFIX_LEN,
            }
        ),
))]
pub fn ledger_end_key_valid(
    kind: LedgerTableKind,
    is_bound_place: bool,
    place_len: usize,
    id_len: usize,
) -> bool {
    let placed = match kind {
        LedgerTableKind::Blocks => place_len == 8,
        LedgerTableKind::Parents | LedgerTableKind::Times | LedgerTableKind::EndsOrSeeds => is_bound_place,
    };
    placed && id_len == ledger_end_key_length(kind)
}

/// Decodes a seed row's stored `whole` flag (`0 = false`, `1 = true`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        raw == 0u64 <==> out == Some(false),
        raw == 1u64 <==> out == Some(true),
        raw > 1u64 <==> out is None,
))]
pub fn seed_whole_from_u64(raw: u64) -> Option<bool> {
    match raw {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// Checks whether a seed row already counts a table row at `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (whole || (has_reached && key_le_reached)),
))]
pub fn seed_counts_key(whole: bool, has_reached: bool, key_le_reached: bool) -> bool {
    whole || (has_reached && key_le_reached)
}

/// Checks whether one scope value is admitted by its column type (or null when nullable).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ty_admits || (nullable && is_null)),
))]
pub fn scope_value_admitted(ty_admits: bool, nullable: bool, is_null: bool) -> bool {
    ty_admits || (nullable && is_null)
}

/// Checks whether a stored parent or timeline row matches its expected key and bound id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row_key_matches && block_bound_matches),
))]
pub fn bound_row_identity_matches(row_key_matches: bool, block_bound_matches: bool) -> bool {
    row_key_matches && block_bound_matches
}

/// Whether a table in `OwnTable::named` is in the engine's own schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_own_schema && known_name),
))]
pub fn own_table_of_name(is_own_schema: bool, known_name: bool) -> bool {
    is_own_schema && known_name
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> credits_ok && (!(mode is Exact) || !overlap) && same_key && same_id,
))]
pub(crate) fn parent_valid(credits_ok: bool, mode: ParentModeTag, overlap: bool, same_key: bool, same_id: bool) -> Option<()> {
    if credits_ok && parent_exact_disjoint_ok(mode, overlap) && bound_row_identity_matches(same_key, same_id) { Some(()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if length == 0 { None } else { Some(reached) },
))]
pub(crate) fn seed_cursor<T>(length: usize, reached: T) -> Option<T> {
    if length == 0 { None } else { Some(reached) }
}
