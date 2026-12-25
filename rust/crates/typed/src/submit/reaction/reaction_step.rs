//! Pure verified decision steps for `submit/reaction.rs`.
//!
//! Covers reaction read-scope and ownership checks, retry conflict classification,
//! interest and lane-mutation validation, superseded-firing checks, repartition
//! admission, and gated-consume arm detection.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of an enrollment retry against an already-bound interest.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RetryConflictKind {
    Matches,
    UseRepartition,
    OtherConflict,
}

/// Verdict for `ReactionInterest::check`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum InterestCheckVerdict {
    Ok,
    NilId,
    InvalidTable,
    InvalidMembers,
    RangeAndKeyed,
    InvalidDeclaredKey,
}

/// Checks whether a reaction operation has unrestricted read scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_unrestricted,
))]
pub fn read_scope_is_unrestricted(is_unrestricted: bool) -> bool {
    is_unrestricted
}

/// Classifies an enrollment retry after principal ownership has been verified.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Matches <==> same_interest,
        out is UseRepartition <==> (!same_interest && same_keyed_identity),
        out is OtherConflict <==> (!same_interest && !same_keyed_identity),
))]
pub fn retry_conflict_kind(same_interest: bool, same_keyed_identity: bool) -> RetryConflictKind {
    if same_interest {
        RetryConflictKind::Matches
    } else if same_keyed_identity {
        RetryConflictKind::UseRepartition
    } else {
        RetryConflictKind::OtherConflict
    }
}

/// Validates a `ReactionInterest`'s structural invariants in priority order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NilId <==> id_is_nil,
        out is InvalidTable <==> (!id_is_nil && !table_valid),
        out is InvalidMembers <==> (!id_is_nil && table_valid && !members_valid),
        out is RangeAndKeyed <==> (!id_is_nil && table_valid && members_valid && has_keyed && has_range),
        out is InvalidDeclaredKey <==> (
            !id_is_nil && table_valid && members_valid && has_keyed && !has_range && !declared_key_ok
        ),
        out is Ok <==> (
            !id_is_nil && table_valid && members_valid && (!has_keyed || (!has_range && declared_key_ok))
        ),
))]
pub fn interest_check_verdict(
    id_is_nil: bool,
    table_valid: bool,
    members_valid: bool,
    has_keyed: bool,
    has_range: bool,
    declared_key_ok: bool,
) -> InterestCheckVerdict {
    if id_is_nil {
        InterestCheckVerdict::NilId
    } else if !table_valid {
        InterestCheckVerdict::InvalidTable
    } else if !members_valid {
        InterestCheckVerdict::InvalidMembers
    } else if has_keyed && has_range {
        InterestCheckVerdict::RangeAndKeyed
    } else if has_keyed && !declared_key_ok {
        InterestCheckVerdict::InvalidDeclaredKey
    } else {
        InterestCheckVerdict::Ok
    }
}

/// Checks whether a member selector place byte length is non-empty and within `max_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len > 0usize && len <= max_bytes),
))]
pub fn place_len_valid(len: usize, max_bytes: usize) -> bool {
    len > 0 && len <= max_bytes
}

/// Checks whether a member selector family prefix length is within `max_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len <= max_bytes,
))]
pub fn family_len_valid(len: usize, max_bytes: usize) -> bool {
    len <= max_bytes
}

/// Checks whether a `ReactionMutation::Repartition` has a non-nil id and nonzero expected generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id_not_nil && expected_gen != 0u64),
))]
pub fn repartition_mutation_valid(id_not_nil: bool, expected_gen: u64) -> bool {
    id_not_nil && expected_gen != 0
}

/// Checks whether a `ReactionLaneMutation` satisfies all syntactic bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            reaction_not_nil
            && place_valid
            && layout_gen != 0u64
            && revised_at >= layout_gen
            && firing_not_nil
            && cursor_valid
            && lost_ok
        ),
))]
pub fn lane_mutation_valid(
    reaction_not_nil: bool,
    place_valid: bool,
    layout_gen: u64,
    revised_at: u64,
    firing_not_nil: bool,
    cursor_valid: bool,
    lost_ok: bool,
) -> bool {
    reaction_not_nil
        && place_valid
        && layout_gen != 0
        && revised_at >= layout_gen
        && firing_not_nil
        && cursor_valid
        && lost_ok
}

/// Checks whether an arm requires firing-gate re-authorization (at least one effect and one consume).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_effects && consumes_len > 0usize),
))]
pub fn arm_is_gated(has_effects: bool, consumes_len: usize) -> bool {
    has_effects && consumes_len > 0
}

/// Checks whether deterministic event bytes must flip a bit to stay non-nil and distinct from `previous`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_zero || same_as_prev),
))]
pub fn event_bytes_need_tweak(is_zero: bool, same_as_prev: bool) -> bool {
    is_zero || same_as_prev
}
