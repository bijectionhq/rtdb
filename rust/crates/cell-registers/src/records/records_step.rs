//! Pure verified decision steps carved from `cell-registers/src/records.rs`.
//!
//! Covers route-generation saturating advance, founder-lineage inheritance, provisioned-birth
//! equivalence, split-source and digest-extension validation, birth-record feed-key/seed/end
//! guards, import conflict resolution, immutable-lineage rebuild refusal filtering, membership checkpoint
//! emptiness, shard-scope matching, probe coverage, and writer advertisement matching.
//!
//! `verification/verus/cell_idx_engine_steps` mounts this file and `rust/crates/cell-registers` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Prefer the newest matching receipt, then the retained suspension fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if newest_matches { Some(newest) } else if fence_matches { fence } else { None },
))]
pub(super) fn select_seal<T>(newest: T, newest_matches: bool, fence: Option<T>, fence_matches: bool) -> Option<T> {
    if newest_matches { return Some(newest); }
    if fence_matches { fence } else { None }
}

/// The byte budget counts the original statement, including surrounding whitespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (trimmed_bytes > 0 && original_bytes <= limit),
))]
pub fn statement_allowed(trimmed_bytes: usize, original_bytes: usize, limit: usize) -> bool {
    trimmed_bytes != 0 && original_bytes <= limit
}

/// Monotone saturating increment of a route generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        current < u64::MAX ==> out == current + 1,
        current == u64::MAX ==> out == u64::MAX,
))]
pub fn next_route_generation(current: u64) -> u64 {
    if current < u64::MAX { current + 1 } else { u64::MAX }
}

/// Whether a birth record inherits its founder lineage from a fork or loss successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_fork_source || has_reservation_pool || has_succeeds),
))]
pub fn inherits_founder_lineage(
    has_fork_source: bool,
    has_reservation_pool: bool,
    has_succeeds: bool,
) -> bool {
    has_fork_source || has_reservation_pool || has_succeeds
}

/// Whether two provisioned records reserve the exact same caller birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (owned && same_request && same_pool && same_stale_bound && same_held),
))]
pub fn same_provisioned_birth(
    owned: bool,
    same_request: bool,
    same_pool: bool,
    same_stale_bound: bool,
    same_held: bool,
) -> bool {
    owned && same_request && same_pool && same_stale_bound && same_held
}

/// Whether an explicit split source names a non-nil database and a positive timed cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!db_is_nil && cut_position > 0 && has_cut_time),
))]
pub fn split_source_valid(db_is_nil: bool, cut_position: u64, has_cut_time: bool) -> bool {
    !db_is_nil && cut_position > 0 && has_cut_time
}

/// Whether `TerminalSealEvidenceRecord::digest` hashes the split/retention tail section.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (children_len > 0 || has_source || retain_for != 0),
))]
pub fn has_split_digest_extension(
    children_len: usize,
    has_source: bool,
    retain_for: u64,
) -> bool {
    children_len > 0 || has_source || retain_for != 0
}

/// An absent record and a fence without a birth statement both fail the order's birth check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> statement == Some(true),
))]
pub(super) fn birth_published(statement: Option<bool>) -> bool {
    matches!(statement, Some(true))
}

/// Whether a birth record needs its default database-id feed key populated before creation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (feed_key_len == 0),
))]
pub fn needs_default_feed_key(feed_key_len: usize) -> bool {
    feed_key_len == 0
}

/// Whether a birth record needs a fresh audience seed drawn before creation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_statement && !has_seed),
))]
pub fn needs_drawn_seed(has_statement: bool, has_seed: bool) -> bool {
    has_statement && !has_seed
}

/// Whether a birth record's feed key fits within the maximum permitted byte length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (feed_key_len <= max_len),
))]
pub fn feed_key_within_limit(feed_key_len: usize, max_len: usize) -> bool {
    feed_key_len <= max_len
}

/// Whether writing a new birth record is blocked by an already-recorded end or unborn birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (binding_absent && (has_ended || has_unborn)),
))]
pub fn birth_blocked_by_recorded_end(
    binding_absent: bool,
    has_ended: bool,
    has_unborn: bool,
) -> bool {
    binding_absent && (has_ended || has_unborn)
}

/// Whether an import birth-record conflict returns `Conflict` immediately instead of deleting a loser.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_record || !birth_reserved),
))]
pub fn import_conflict_stops(same_record: bool, birth_reserved: bool) -> bool {
    same_record || !birth_reserved
}

/// Whether a database route is reserved for an import rather than an attaching fork preparation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (birth_reserved && !attaches),
))]
pub fn import_holds_birth(birth_reserved: bool, attaches: bool) -> bool {
    birth_reserved && !attaches
}

/// Whether `refuse_immutable_rebuild` propagates an error (ignoring `BIRTH_UNRECORDED` before receipt lookup).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_err && !is_unrecorded_code),
))]
pub fn refuse_immutable_keeps_error(is_err: bool, is_unrecorded_code: bool) -> bool {
    is_err && !is_unrecorded_code
}

/// Checkpoint version 0 always denotes the empty membership view without reading shards.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (version == 0),
))]
pub fn membership_view_is_empty_checkpoint(version: u64) -> bool {
    version == 0
}

/// Whether two pools share the same shard scope (identical pool, or identical non-empty domain and class).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_pool || (has_domain && has_class && domain_eq && class_eq)),
))]
pub fn same_shard_scope_matches(
    same_pool: bool,
    has_domain: bool,
    has_class: bool,
    domain_eq: bool,
    class_eq: bool,
) -> bool {
    same_pool || (has_domain && has_class && domain_eq && class_eq)
}

/// Whether a member-page probe achieved complete coverage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == proves_absence,
))]
pub fn probe_coverage_is_complete(proves_absence: bool) -> bool {
    proves_absence
}

/// Whether a scanned member advertisement satisfies a live writer-key lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (key_matches && expires_at_millis > now_millis),
))]
pub fn writer_member_matches(key_matches: bool, expires_at_millis: i64, now_millis: i64) -> bool {
    key_matches && expires_at_millis > now_millis
}

/// Whether a listed pool key belongs to a non-control data pool under a membership family.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!is_control_pool && matches_family),
))]
pub fn pool_key_is_data_member(is_control_pool: bool, matches_family: bool) -> bool {
    !is_control_pool && matches_family
}
