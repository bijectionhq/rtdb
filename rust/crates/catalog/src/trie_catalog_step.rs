//! Pure verified state-decision, bounds, and counting steps for `trie_catalog.rs`.
//!
//! Covers unit-set descriptor validation, positive metadata size filtering, trie data-size
//! conversion, version interval coverage, fork-cap metadata gating, intrinsic and derived
//! artefact matching, empty table pruning, cold-offload eligibility, capped trie accounting,
//! and 32-byte digest/identity length validation.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/catalog` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of a published descriptor's optional unit-set fields.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnitSetVerdict {
    Present,
    Absent,
    Invalid,
}

/// Validates that a published descriptor either omits both unit-set fields or gives an object with positive count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Present <==> (has_object && (count matches Some(c) && c > 0u64)),
        out is Absent <==> (!has_object && count is None),
        out is Invalid <==> (!(has_object && (count matches Some(c) && c > 0u64)) && !(!has_object && count is None)),
))]
pub fn unit_set_fields_valid(has_object: bool, count: Option<u64>) -> UnitSetVerdict {
    match count {
        Some(c) if has_object && c > 0 => UnitSetVerdict::Present,
        None if !has_object => UnitSetVerdict::Absent,
        _ => UnitSetVerdict::Invalid,
    }
}

/// Keeps a metadata file length only when strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> v == size && size > 0u64,
        out is None ==> size == 0u64,
))]
pub fn positive_metadata_size(size: u64) -> Option<u64> {
    if size > 0 {
        Some(size)
    } else {
        None
    }
}

/// Converts a trie data file byte length into `i64` if it fits in `[0, i64::MAX]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> v as int == size as int && size <= i64::MAX as u64,
        out is None ==> size > i64::MAX as u64,
))]
pub fn data_size_i64(size: u64) -> Option<i64> {
    if size <= i64::MAX as u64 {
        Some(size as i64)
    } else {
        None
    }
}

/// Whether a trie spanning `[first, through]` may hold rows in the nonempty interval `(after, upper]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (after < upper && through > after && match first {
            Some(f) => f <= upper,
            None => true,
        }),
))]
pub fn trie_covers_interval(after: u64, upper: u64, through: u64, first: Option<u64>) -> bool {
    if !(after < upper && through > after) {
        return false;
    }
    match first {
        Some(f) => f <= upper,
        None => true,
    }
}

/// Whether a file may hold rows at `floor`, accounting for a fork cap that may uncover closed rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_cap || key_holds),
))]
pub fn may_hold_under_cap(has_cap: bool, key_holds: bool) -> bool {
    has_cap || key_holds
}

/// Whether a trie's key recency and written-through coordinates are directly readable (`!has_cap`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !has_cap,
))]
pub fn cap_allows_key_bounds(has_cap: bool) -> bool {
    !has_cap
}

/// Whether an artefact record matches an intrinsic descriptor's kind and format generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind_eq && format_eq),
))]
pub fn artefact_matches_intrinsic(kind_eq: bool, format_eq: bool) -> bool {
    kind_eq && format_eq
}

/// Whether a derived artefact record matches kind, format generation, resolved owner view, and origin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind_eq && format_eq && view_eq && origin_eq),
))]
pub fn derived_covers_record(
    kind_eq: bool,
    format_eq: bool,
    view_eq: bool,
    origin_eq: bool,
) -> bool {
    kind_eq && format_eq && view_eq && origin_eq
}

/// Whether a table's entry in `TrieCatalog` holds neither hot tries nor cold manifests and can be removed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tries_empty && cold_empty),
))]
pub fn table_entry_empty(tries_empty: bool, cold_empty: bool) -> bool {
    tries_empty && cold_empty
}

/// Whether a trie key is eligible for cold-manifest offloading (compacted level `> 0` with recency).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (level > 0i64 && has_recency),
))]
pub fn offload_key_eligible(level: i64, has_recency: bool) -> bool {
    level > 0 && has_recency
}

/// Saturating increment of a table's fork-capped trie counter when inserting a trie.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_cap ==> out == capped,
        has_cap && capped < usize::MAX ==> out as int == capped as int + 1,
        has_cap && capped == usize::MAX ==> out == usize::MAX,
))]
pub fn capped_increment(capped: usize, has_cap: bool) -> usize {
    if has_cap && capped < usize::MAX {
        capped + 1
    } else {
        capped
    }
}

/// Saturating decrement of a table's fork-capped trie counter when offloading a trie.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_cap ==> out == capped,
        has_cap && capped > 0usize ==> out as int == capped as int - 1,
        has_cap && capped == 0usize ==> out == 0usize,
))]
pub fn capped_decrement(capped: usize, has_cap: bool) -> usize {
    if has_cap && capped > 0 {
        capped - 1
    } else {
        capped
    }
}

/// Whether an index section projection identity byte slice has exact length 32.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == 32usize),
))]
pub fn section_identity_len_valid(len: usize) -> bool {
    len == 32
}

/// Whether a physical object SHA-256 digest byte slice has exact length 32.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == 32usize),
))]
pub fn sha256_len_valid(len: usize) -> bool {
    len == 32
}
