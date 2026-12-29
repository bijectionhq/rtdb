//! Pure verified state-decision, validation, and wire-codec steps for `cold_manifest.rs`.
//!
//! Covers cold-source descriptor consistency, entry/summary time-range and run-count
//! validation, wire version checking, monotonic erasure-settlement advancement,
//! saturating byte totals, wire option-tag classification, string framing bounds,
//! `read_through` backfill routing, and `ColdArchiveRoot::replace_summary` conflict verdicts.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/catalog` verifies it in place.

#![allow(unexpected_cfgs, clippy::manual_range_contains)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a cold run's source descriptor agrees with its manifest entry fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_first && trie_key_eq && meta_key_eq && data_key_eq && compartment_eq),
))]
pub fn source_matches_entry(
    has_first: bool,
    trie_key_eq: bool,
    meta_key_eq: bool,
    data_key_eq: bool,
    compartment_eq: bool,
) -> bool {
    has_first && trie_key_eq && meta_key_eq && data_key_eq && compartment_eq
}

/// Whether a run or summary's `system_from` and `recency` timestamp intervals are ordered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (min_system_from <= max_system_from && min_recency <= max_recency),
))]
pub fn time_bounds_valid(
    min_system_from: i64,
    max_system_from: i64,
    min_recency: i64,
    max_recency: i64,
) -> bool {
    min_system_from <= max_system_from && min_recency <= max_recency
}

/// Whether a cold manifest's run count lies in `1..=max_runs`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count >= 1u64 && count <= max_runs),
))]
pub fn entry_count_valid(count: u64, max_runs: u64) -> bool {
    count >= 1 && count <= max_runs
}

/// Whether a decoded cold manifest carries the expected wire format version tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version == expected),
))]
pub fn manifest_version_valid(version: u8, expected: u8) -> bool {
    version == expected
}

/// Whether a cold manifest summary lags the table's latest erase version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (settled_through < last_erase),
))]
pub fn needs_erasure_settlement(settled_through: u64, last_erase: u64) -> bool {
    settled_through < last_erase
}

/// Monotonic advance of a cold run's settled physical-erasure version watermark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= current && out >= next,
        out == current || out == next,
))]
pub fn advance_settled_version(current: u64, next: u64) -> u64 {
    if next > current {
        next
    } else {
        current
    }
}

/// Saturating accumulation of cold-manifest payload bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (acc as int + added as int <= u64::MAX as int)
            ==> out as int == acc as int + added as int,
        (acc as int + added as int > u64::MAX as int)
            ==> out == u64::MAX,
))]
pub fn saturating_byte_total(acc: u64, added: u64) -> u64 {
    if added <= u64::MAX - acc {
        acc + added
    } else {
        u64::MAX
    }
}

/// Wire option tag classification for `rtdb.cold-manifest.v3` optional fields.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OptionTagKind {
    None,
    Some,
    Invalid,
}

/// Decodes a canonical 1-byte optional field tag (`0` = absent, `1` = present, else invalid).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (tag == 0u8),
        out is Some <==> (tag == 1u8),
        out is Invalid <==> (tag != 0u8 && tag != 1u8),
))]
pub fn option_tag_kind(tag: u8) -> OptionTagKind {
    if tag == 0 {
        OptionTagKind::None
    } else if tag == 1 {
        OptionTagKind::Some
    } else {
        OptionTagKind::Invalid
    }
}

/// Whether a length-prefixed wire string fits inside the remaining unread payload bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len <= remaining),
))]
pub fn str_len_fits(len: usize, remaining: usize) -> bool {
    len <= remaining
}

/// Routing decision for `ColdSource::read_through` when resolving successor descriptors.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadThroughAction {
    KeepFollowed,
    MergeBackfills,
}

/// Decides whether `ColdSource::read_through` merges original descriptor backfills into `followed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MergeBackfills <==> (has_view && !same_metadata && view_matches),
        out is KeepFollowed <==> (!has_view || same_metadata || !view_matches),
))]
pub fn read_through_action(
    has_view: bool,
    same_metadata: bool,
    view_matches: bool,
) -> ReadThroughAction {
    if has_view && !same_metadata && view_matches {
        ReadThroughAction::MergeBackfills
    } else {
        ReadThroughAction::KeepFollowed
    }
}

/// Outcome of locating and checking collisions for `ColdArchiveRoot::replace_summary`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReplaceSummaryVerdict {
    Apply,
    MissingOld,
    DuplicateNew,
}

/// Classifies the replacement scan outcome: missing target takes precedence over collision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingOld <==> !found_old,
        out is DuplicateNew <==> (found_old && collides),
        out is Apply <==> (found_old && !collides),
))]
pub fn replace_summary_verdict(found_old: bool, collides: bool) -> ReplaceSummaryVerdict {
    if !found_old {
        ReplaceSummaryVerdict::MissingOld
    } else if collides {
        ReplaceSummaryVerdict::DuplicateNew
    } else {
        ReplaceSummaryVerdict::Apply
    }
}

/// Whether an object named by a cold run's source descriptor is distinct from its data and metadata keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_data_key && !is_meta_key),
))]
pub fn extra_referenced_object(is_data_key: bool, is_meta_key: bool) -> bool {
    !is_data_key && !is_meta_key
}
