//! Pure verified decision steps carved from `cell-due/src/due_queue.rs`.
//!
//! Covers binary bucket-digit validation, kind marker validation, non-negative time
//! normalization, expiry extension comparison, claimed-job matching, shard split/merge gating,
//! due-batch cutoff checks, retime deadline/turn updates, summary refresh rules, and unindex
//! read checks.
//!
//! `verification/verus/cell_idx_engine_steps` mounts this file and `rust/crates/cell-due` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Structural validation class for a parsed `DueKind`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DueKindTag {
    RowDeadline,
    AfterErase,
    ScopeJob,
    IndexExpiry,
    Other,
}

/// Precheck outcome before attempting a shard split CAS.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SplitCheck {
    AlreadySplit,
    AlreadyMerging,
    NoGeneration,
    Proceed,
}

/// Storage write action chosen by `unindex_act` when persisting the updated subject index.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnindexStoreAction {
    DeleteSubject,
    CasUpdate,
}

/// Whether one byte of a bucket prefix is an ASCII binary digit (`'0'` or `'1'`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (byte == b'0' || byte == b'1'),
))]
pub fn bucket_digit_valid(byte: u8) -> bool {
    byte == b'0' || byte == b'1'
}

/// Validates kind-specific structural requirements for a marker parsed from a subject index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        tag is RowDeadline ==> out == has_row_subj,
        tag is AfterErase ==> out == is_after_erase,
        tag is ScopeJob ==> out == is_scope_job,
        tag is IndexExpiry ==> out == has_index_expiry_token,
        tag is Other ==> out,
))]
pub fn marker_kind_valid(
    tag: DueKindTag,
    has_row_subj: bool,
    is_after_erase: bool,
    is_scope_job: bool,
    has_index_expiry_token: bool,
) -> bool {
    match tag {
        DueKindTag::RowDeadline => has_row_subj,
        DueKindTag::AfterErase => is_after_erase,
        DueKindTag::ScopeJob => is_scope_job,
        DueKindTag::IndexExpiry => has_index_expiry_token,
        DueKindTag::Other => true,
    }
}

/// Whether an indexed item is merely waiting (zero consecutive failures and no active claim).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (failures == 0u8 && !has_claim),
))]
pub fn marker_waits_idle(failures: u8, has_claim: bool) -> bool {
    failures == 0 && !has_claim
}

/// Clamps a scheduled millisecond timestamp at zero for lexicographic key formatting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        at > 0 ==> out == at,
        at <= 0 ==> out == 0,
))]
pub fn due_time_non_negative(at: i64) -> i64 {
    if at > 0 { at } else { 0 }
}

/// Validates a parsed time-index key: waits must be non-negative and canonical formatting must match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!waits_negative && key_matches),
))]
pub fn work_key_valid(waits_negative: bool, key_matches: bool) -> bool {
    !waits_negative && key_matches
}

/// Whether a shard summary holds neither a ready due time nor any in-flight announcements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_next_due && publishing_empty),
))]
pub fn summary_is_empty(has_next_due: bool, publishing_empty: bool) -> bool {
    !has_next_due && publishing_empty
}

/// Whether an incoming unbound timer expiry strictly extends the currently held expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_before && has_now && now > before),
))]
pub fn later_expiry_replaces(has_before: bool, before: i64, has_now: bool, now: i64) -> bool {
    has_before && has_now && now > before
}

/// Whether a named due occurrence matches the incoming marker's exact id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_named_kind && same_id),
))]
pub fn armed_is_named_match(is_named_kind: bool, same_id: bool) -> bool {
    is_named_kind && same_id
}

/// Whether an indexed job entry represents a live claim held by `node` for the expected marker at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_node && same_kind && same_id && now < marker_at),
))]
pub fn claimed_job_matches(
    same_node: bool,
    same_kind: bool,
    same_id: bool,
    now: i64,
    marker_at: i64,
) -> bool {
    same_node && same_kind && same_id && now < marker_at
}

/// Classifies the current shard-map state before attempting a shard split.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (has_split && !split_merging) ==> out is AlreadySplit,
        (has_split && split_merging) ==> out is AlreadyMerging,
        (!has_split && !has_generation) ==> out is NoGeneration,
        (!has_split && has_generation) ==> out is Proceed,
))]
pub fn split_precheck(has_split: bool, split_merging: bool, has_generation: bool) -> SplitCheck {
    if has_split {
        if split_merging {
            SplitCheck::AlreadyMerging
        } else {
            SplitCheck::AlreadySplit
        }
    } else if !has_generation {
        SplitCheck::NoGeneration
    } else {
        SplitCheck::Proceed
    }
}

/// Whether a child shard blocks merging its parent back into a single shard.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (child_has_split || child_non_empty),
))]
pub fn merge_child_blocked(child_has_split: bool, child_non_empty: bool) -> bool {
    child_has_split || child_non_empty
}

/// Whether a scanned time-index entry lies strictly past the requested `until` cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (at > until),
))]
pub fn due_entry_past_until(at: i64, until: i64) -> bool {
    at > until
}

/// Whether `refresh_summary` can stop because the removed timestamp was not the shard's minimum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_next_due || removed != next_due),
))]
pub fn summary_refresh_stops(removed: i64, has_next_due: bool, next_due: i64) -> bool {
    !has_next_due || removed != next_due
}

/// Unwraps an optional wait duration, defaulting absent waits to zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        waits matches Some(w) ==> out == w,
        waits is None ==> out == 0i64,
))]
pub fn effective_wait(waits: Option<i64>) -> i64 {
    match waits {
        Some(w) => w,
        None => 0,
    }
}

/// Whether a successful retime of a pays-all-owed kind advances the stored deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (succeeded && pays_all_owed),
))]
pub fn retime_updates_deadline(succeeded: bool, pays_all_owed: bool) -> bool {
    succeeded && pays_all_owed
}

/// Whether a fire-ending retime immediately reschedules at `now` instead of `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if ends && fires_again { now } else { at },
))]
pub fn retime_target_instant(ends: bool, fires_again: bool, now: i64, at: i64) -> i64 {
    if ends && fires_again { now } else { at }
}

/// Whether clearing a generation must refresh its shard summary minimum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_dispose || has_parent),
))]
pub fn clear_refreshes_summary(is_dispose: bool, has_parent: bool) -> bool {
    is_dispose || has_parent
}

/// Chooses whether `unindex_act` deletes an emptied subject register or updates it via CAS.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        index_empty ==> out is DeleteSubject,
        !index_empty ==> out is CasUpdate,
))]
pub fn unindex_store_action(index_empty: bool) -> UnindexStoreAction {
    if index_empty {
        UnindexStoreAction::DeleteSubject
    } else {
        UnindexStoreAction::CasUpdate
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pays_all && (delayed || at == 0)))]
pub(super) fn signals_owed_work(at: i64, delayed: bool, pays_all: bool) -> bool {
    (at == 0 || delayed) && pays_all
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !same_revision || publishing > 0))]
pub(super) fn may_publish_minimum(same_revision: bool, publishing: usize) -> bool {
    same_revision && publishing == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !same_generation || !same_shard))]
pub(super) fn current_deadline(same_generation: bool, same_shard: bool) -> bool {
    same_generation && same_shard
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> archive && after_erase && claim))]
pub(super) fn advances_archive_turn(claim: bool, after_erase: bool, archive: bool) -> bool {
    claim && after_erase && archive
}
