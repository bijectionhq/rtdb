//! Pure verified state-decision and validation steps for `table_keys.rs`.
//!
//! Covers physical data-format extension classification, path-component validation,
//! artefact packing/scope/record checks, trie-key level/bucket/ordinal/read validation,
//! artefact-pack membership bounds, owner-prefix routing, and `ObjectId` hex framing.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/format` verifies it in place.

#![allow(unexpected_cfgs, clippy::manual_range_contains)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of a storage key's file extension for `DataFormat::from_key`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatKind {
    Parquet,
    ArrowIpc,
    Unknown,
}

/// Maps extension-suffix flags to `FormatKind`, checking `.parquet` before `.arrow`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Parquet <==> is_parquet,
        out is ArrowIpc <==> (!is_parquet && is_arrow),
        out is Unknown <==> (!is_parquet && !is_arrow),
))]
pub fn format_from_ext(is_parquet: bool, is_arrow: bool) -> FormatKind {
    if is_parquet {
        FormatKind::Parquet
    } else if is_arrow {
        FormatKind::ArrowIpc
    } else {
        FormatKind::Unknown
    }
}

/// Whether a text segment is a valid single storage-path component (non-empty, not `.`/`..`, no separator).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_empty && !is_dot && !has_sep),
))]
pub fn path_component_valid(is_empty: bool, is_dot: bool, has_sep: bool) -> bool {
    !is_empty && !is_dot && !has_sep
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum ArtefactRoute {
    InvalidKind,
    InvalidEncoding,
    Direct,
    Pack,
}

/// Reject the first invalid component in path order before choosing the owner directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidKind <==> !kind_ok,
        out is InvalidEncoding <==> (kind_ok && !encoding_ok),
        out is Direct <==> (kind_ok && encoding_ok && !packed),
        out is Pack <==> (kind_ok && encoding_ok && packed),
))]
pub(crate) fn artefact_route(kind_ok: bool, encoding_ok: bool, packed: bool) -> ArtefactRoute {
    if !kind_ok {
        ArtefactRoute::InvalidKind
    } else if !encoding_ok {
        ArtefactRoute::InvalidEncoding
    } else if packed {
        ArtefactRoute::Pack
    } else {
        ArtefactRoute::Direct
    }
}

/// Whether the presence of the `packs/` prefix matches an `ArtefactOwner::Pack` owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (packed_prefix == is_pack_owner),
))]
pub fn artefact_packed_matches(packed_prefix: bool, is_pack_owner: bool) -> bool {
    packed_prefix == is_pack_owner
}

/// Whether a compaction output level is strictly above level 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (level >= 1i64),
))]
pub fn compacted_level_valid(level: i64) -> bool {
    level >= 1
}

/// Whether a trie key's bucket digits and recency year satisfy structural bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (buckets_ok && !negative_year),
))]
pub fn trie_key_parts_valid(buckets_ok: bool, negative_year: bool) -> bool {
    buckets_ok && !negative_year
}

/// Checked ordinal addition `planned_ordinal + nth` for `TrieKey::beside`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> v as int == planned_ordinal as int + nth as int,
        out is None ==> planned_ordinal as int + nth as int > u64::MAX as int,
))]
pub fn beside_ordinal(planned_ordinal: u64, nth: u64) -> Option<u64> {
    planned_ordinal.checked_add(nth)
}

/// Whether `TrieKey::read` consumed the entire key and only accepted `-r+` for years above 9999.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (end == plain_len && (same_len || year_gt_9999)),
))]
pub fn read_key_exact(end: usize, plain_len: usize, same_len: bool, year_gt_9999: bool) -> bool {
    end == plain_len && (same_len || year_gt_9999)
}

/// Whether an `ArtefactPack`'s member count, total spelled length, levels/recency, and disjointness are valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len >= 2usize && len <= max_members && spelled_len <= 512usize
        && !has_l0_or_mixed_recency && all_apart),
))]
pub fn artefact_pack_valid(
    len: usize,
    max_members: usize,
    spelled_len: usize,
    has_l0_or_mixed_recency: bool,
    all_apart: bool,
) -> bool {
    len >= 2 && len <= max_members && spelled_len <= 512 && !has_l0_or_mixed_recency && all_apart
}

/// Prefix-based routing for `ArtefactOwner::from_str`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerParseKind {
    Pack,
    Group,
    Trie,
}

/// Routes a serialized owner key to `Pack`, `Group`, or `Trie` parsing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Pack <==> starts_pack,
        out is Group <==> (!starts_pack && starts_g),
        out is Trie <==> (!starts_pack && !starts_g),
))]
pub fn owner_parse_kind(starts_pack: bool, starts_g: bool) -> OwnerParseKind {
    if starts_pack {
        OwnerParseKind::Pack
    } else if starts_g {
        OwnerParseKind::Group
    } else {
        OwnerParseKind::Trie
    }
}

/// Whether the trailing SHA-256 hex segment of an `ObjectId` key has exact length 64, is ASCII, and ends the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (hex_len == 64usize && is_ascii && !has_trailing),
))]
pub fn object_id_hex_valid(hex_len: usize, is_ascii: bool, has_trailing: bool) -> bool {
    hex_len == 64 && is_ascii && !has_trailing
}

/// Whether a protobuf `ArtefactRecord`'s `pack_members` list stays within `max_members`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len <= max_members),
))]
pub fn pack_members_len_valid(len: usize, max_members: usize) -> bool {
    len <= max_members
}

/// Whether an `ArtefactRecord` matches an `ArtefactId` on both ordinal and encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (record_ordinal == id_ordinal && encoding_eq),
))]
pub fn artefact_record_names(record_ordinal: u32, id_ordinal: u32, encoding_eq: bool) -> bool {
    record_ordinal == id_ordinal && encoding_eq
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> level > i64::MAX || epoch > i64::MAX,
    out matches Some(value) ==> value == level,
))]
pub fn place_level(level: u64, epoch: u64) -> Option<i64> {
    if level > i64::MAX as u64 || epoch > i64::MAX as u64 { None } else { Some(level as i64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> year > i32::MAX,
    out matches Some(value) ==> value == year,
))]
pub fn calendar_year(year: u32) -> Option<i32> {
    if year > i32::MAX as u32 { None } else { Some(year as i32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (packed == pack_owner && kind_ok && encoding_ok),
))]
pub fn artefact_parts(packed: bool, pack_owner: bool, kind_ok: bool, encoding_ok: bool) -> bool {
    artefact_packed_matches(packed, pack_owner) && kind_ok && encoding_ok
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match built { Ok(pack) if canonical => Some(pack), _ => None },
))]
pub fn canonical_pack<P, E>(built: Result<P, E>, canonical: bool) -> Option<P> {
    match built {
        Ok(pack) if canonical => Some(pack),
        Ok(_) | Err(_) => None,
    }
}
