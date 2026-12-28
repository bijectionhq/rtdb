//! Pure witness context, token sizing, read-place, summary-clock, and membership
//! decision state machines carved from `index-witness::witness`.
//!
//! `verification/verus/w9_cilq_steps` mounts this file and `rust/crates/index-witness` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Wire encoding family selected for a `WitnessEvidence` payload.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WitnessEncodeMode {
    Plain,
    Membership,
}

/// Classification of the places a read touched for `DerivedFootprint::read_places`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadPlacesDecision {
    FromRowScope,
    Selected,
    Captured,
    Unknown,
}

/// How a `KeptCount` boundary is handled by `SummaryClock::admit_kept`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeptBoundaryAction {
    Ignore,
    AdmitNow,
    ScheduleFuture,
}

/// Whether a witness's captured database, incarnation, and reader scope match the evaluator context.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && incarnation_matches && scope_matches),
))]
pub fn witness_context_matches(
    db_matches: bool,
    incarnation_matches: bool,
    scope_matches: bool,
) -> bool {
    db_matches && incarnation_matches && scope_matches
}

/// Selects plain vs membership witness wire framing.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        has_membership ==> (mode is Membership),
        !has_membership ==> (mode is Plain),
))]
pub fn witness_encode_mode(has_membership: bool) -> WitnessEncodeMode {
    if has_membership {
        WitnessEncodeMode::Membership
    } else {
        WitnessEncodeMode::Plain
    }
}

/// Whether a serialized witness body fits within `max_bytes` once its tag `prefix_len` is accounted for.
#[cfg_attr(verus_keep_ghost, verus_spec(fits =>
    ensures
        fits == (prefix_len <= max_bytes && size <= (max_bytes - prefix_len) as u64),
))]
pub fn witness_payload_fits(size: u64, prefix_len: usize, max_bytes: usize) -> bool {
    prefix_len <= max_bytes && size <= (max_bytes - prefix_len) as u64
}

/// Whether a decoded witness token is within the maximum token byte bound.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len <= max_bytes),
))]
pub fn witness_token_len_valid(len: usize, max_bytes: usize) -> bool {
    len <= max_bytes
}

/// Whether a decoded witness's membership presence agrees with the wire encoding tag.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (has_membership == expected_membership),
))]
pub fn witness_membership_tag_matches(has_membership: bool, expected_membership: bool) -> bool {
    has_membership == expected_membership
}

/// Whether an ordered membership identifier has valid non-empty `u16` byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (1 <= len && len <= 65535),
))]
pub fn ordered_member_len_valid(len: usize) -> bool {
    len >= 1 && len <= 65535
}

/// Return the full decoded member exactly when its leading bytes match the requested prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prefix@.len() <= member@.len() && member@.take(prefix@.len() as int) == prefix@ {
        Some(member)
    } else {
        None
    },
))]
pub fn prefixed_member(member: Vec<u8>, prefix: &[u8]) -> Option<Vec<u8>> {
    let found = member.as_slice().starts_with(prefix);
    #[cfg(verus_keep_ghost)]
    proof! {
        if found { assert(member@.take(prefix@.len() as int) =~= prefix@); }
    }
    if found { Some(member) } else { None }
}

/// Whether a ranged watch place's upper bound stays within the place's ordered prefix range.
#[cfg_attr(verus_keep_ghost, verus_spec(bounded =>
    ensures
        bounded == (hi_nonempty && hi_le_end),
))]
pub fn watch_place_range_bounded(hi_nonempty: bool, hi_le_end: bool) -> bool {
    hi_nonempty && hi_le_end
}

/// Classifies `DerivedFootprint::read_places` from row scope, membership presence, and range completeness.
#[cfg_attr(verus_keep_ghost, verus_spec(decision =>
    ensures
        has_row_scope ==> (decision is FromRowScope),
        (!has_row_scope && !has_membership) ==> (decision is Selected),
        (!has_row_scope && has_membership && has_unknown_range) ==> (decision is Unknown),
        (!has_row_scope && has_membership && !has_unknown_range) ==> (decision is Captured),
))]
pub fn read_places_decision(
    has_row_scope: bool,
    has_membership: bool,
    has_unknown_range: bool,
) -> ReadPlacesDecision {
    if has_row_scope {
        ReadPlacesDecision::FromRowScope
    } else if !has_membership {
        ReadPlacesDecision::Selected
    } else if has_unknown_range {
        ReadPlacesDecision::Unknown
    } else {
        ReadPlacesDecision::Captured
    }
}

/// A moving window may reach a later transfer, but never the open end of time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (minus && time < i64::MAX && (moving || time < valid_to)),
))]
pub fn kept_retraction(minus: bool, time: i64, valid_to: i64, moving: bool) -> bool {
    let until = if moving { i64::MAX } else { valid_to };
    minus && time < until
}

/// Decides how `SummaryClock::admit_kept` handles a kept-count contribution.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (rows == 0 || !in_keys || !stay_present) ==> (action is Ignore),
        (rows > 0 && in_keys && stay_present && !has_from) ==> (action is AdmitNow),
        (rows > 0 && in_keys && stay_present && has_from) ==> (action is ScheduleFuture),
))]
pub fn kept_boundary_action(
    rows: u64,
    in_keys: bool,
    stay_present: bool,
    has_from: bool,
) -> KeptBoundaryAction {
    if rows == 0 || !in_keys || !stay_present {
        KeptBoundaryAction::Ignore
    } else if !has_from {
        KeptBoundaryAction::AdmitNow
    } else {
        KeptBoundaryAction::ScheduleFuture
    }
}

/// Whether a scheduled summary-clock boundary at `next` is due at or before `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(due =>
    ensures
        due == (next <= through),
))]
pub fn clock_boundary_due(next: i64, through: i64) -> bool {
    next <= through
}

/// Clamps a commit timestamp to be at least the summary clock's `start` instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        time >= start ==> out == time,
        time < start ==> out == start,
))]
pub fn clock_effective_time(time: i64, start: i64) -> i64 {
    if time >= start { time } else { start }
}

/// Computes the instant strictly before `effective` for advancing pending boundaries, or `None` at `i64::MIN`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        effective > i64::MIN ==> (out matches Some(prev) && prev as int == effective as int - 1),
        effective == i64::MIN ==> (out is None),
))]
pub fn clock_before_commit(effective: i64) -> Option<i64> {
    if effective > i64::MIN {
        Some(effective - 1)
    } else {
        None
    }
}
