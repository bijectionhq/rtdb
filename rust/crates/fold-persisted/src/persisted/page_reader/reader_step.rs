//! Pure verified decision steps for `page_reader.rs`.
//!
//! Covers format detection, prefetch lookahead normalization, page/point/metadata cache admission,
//! erased-row retention, merge-row skipping, zone-map pruning classification, and row-count checks.
//!
//! `verification/verus/fold_tx_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A single unbounded range admits every key, even among narrower ranges.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the range index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> pages == 0 || exists|i: int| 0 <= i < ranges@.len()
        && (#[trigger] ranges@[i]).0@.len() == 0 && ranges@[i].1@.len() == 0,
))]
pub(super) fn skip_feed_keys(pages: usize, ranges: &[(&[u8], &[u8])]) -> bool {
    if pages == 0 { return true; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            pages > 0,
            at <= ranges@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] ranges@[i]).0@.len() != 0 || ranges@[i].1@.len() != 0,
        decreases ranges@.len() - at,
    ))]
    while at < ranges.len() {
        let (lo, hi) = ranges[at];
        if lo.is_empty() && hi.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ranges@[at as int].0@.len() == 0 && ranges@[at as int].1@.len() == 0); }
            return true;
        }
        at += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        96 * pages <= usize::MAX ==> out == 96 * pages,
        96 * pages > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn feed_scratch(pages: usize) -> usize {
    pages.saturating_mul(96)
}

/// A later leaf cannot revoke an earlier match for the same data page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !previous && !possible,
))]
pub(super) fn include_leaf(previous: bool, possible: bool) -> bool {
    previous || possible
}

/// Only a page for which every observed leaf excluded the key may be dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> observed == Some(false),
))]
pub(super) fn keep_feed_page(observed: Option<bool>) -> bool {
    match observed {
        Some(possible) => possible,
        None => true,
    }
}

/// Without a representable wire length prefetch budgets a 64 KiB page.
/// A known empty or reversed range still occupies one byte of the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out > 0,
        match range {
            None => out == 65536,
            Some((start, end)) => if end <= start { out == 1 }
                else if end - start > usize::MAX { out == 65536 }
                else { out == end - start },
        },
))]
pub(super) fn wire_estimate(range: Option<(u64, u64)>) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((64usize << 10usize) == 65536usize) by (bit_vector);
    }
    let Some((start, end)) = range else { return 64 << 10; };
    if end <= start { return 1; }
    let bytes = end - start;
    if bytes > usize::MAX as u64 { 64 << 10 } else { bytes as usize }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= limit, used >= limit ==> out == 0, used < limit ==> out + used == limit,
))]
pub(super) fn prefetch_room(limit: usize, used: usize) -> usize {
    limit.saturating_sub(used)
}

/// The unique buffers cost at least one byte, in addition to both resident wrappers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let charge = (if buffers == 0 { 1int } else { buffers as int }) + resident + events;
        out == if charge <= usize::MAX { charge } else { usize::MAX as int }
    }),
))]
pub(super) fn decoded_charge(buffers: usize, resident: usize, events: usize) -> usize {
    metadata_charge_bytes(buffers, 1, resident).saturating_add(events)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        16 * keys <= usize::MAX ==> out == 16 * keys,
        16 * keys > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn membership_bytes(keys: usize) -> usize {
    keys.saturating_mul(16)
}

/// A cache hit needs the current lease and the exact authenticated extent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> leased && same_object && cached == requested,
))]
pub(super) fn membership_hit(leased: bool, same_object: bool, cached: (u64, u64), requested: (u64, u64)) -> bool {
    leased && same_object && cached.0 == requested.0 && cached.1 == requested.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> trailing == 0,
))]
pub(super) fn complete_membership(trailing: usize) -> bool {
    trailing == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == u64::MAX { count as int } else { count + 1 },
))]
pub(super) fn count_page(count: u64) -> u64 {
    count.saturating_add(1)
}

/// Normalizes prefetch lookahead to at least 1 concurrent page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lookahead_pages >= 1 ==> out == lookahead_pages,
        lookahead_pages == 0 ==> out == 1,
        out >= 1,
))]
pub fn normalized_lookahead(lookahead_pages: usize) -> usize {
    if lookahead_pages >= 1 {
        lookahead_pages
    } else {
        1
    }
}

/// Infers `ArrowIpc` for L0 or run-indexed tries whose format is not otherwise named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !has_known_format && (level == 0 || has_run_index),
))]
pub fn trie_inferred_arrow(has_known_format: bool, level: u32, has_run_index: bool) -> bool {
    !has_known_format && (level == 0 || has_run_index)
}

/// Fast-path vs magic-peek decision for `PageReader::detect_format`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatProbeAction {
    ArrowOpened,
    ParquetOpened,
    Known,
    TooShort,
    PeekMagic,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ArrowOpened <==> has_opened,
        out is ParquetOpened <==> !has_opened && has_parquet,
        out is Known <==> !has_opened && !has_parquet && has_known,
        out is TooShort <==> !has_opened && !has_parquet && !has_known && file_size < 4,
        out is PeekMagic <==> !has_opened && !has_parquet && !has_known && file_size >= 4,
))]
pub fn format_probe_action(
    has_opened: bool,
    has_parquet: bool,
    has_known: bool,
    file_size: u64,
) -> FormatProbeAction {
    if has_opened {
        FormatProbeAction::ArrowOpened
    } else if has_parquet {
        FormatProbeAction::ParquetOpened
    } else if has_known {
        FormatProbeAction::Known
    } else if file_size < 4 {
        FormatProbeAction::TooShort
    } else {
        FormatProbeAction::PeekMagic
    }
}

/// Leading byte length peeked when detecting file magic (`min(file_size, 6)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        file_size <= 6 ==> out == file_size,
        file_size > 6 ==> out == 6,
        out <= 6 && out <= file_size,
))]
pub fn magic_prefix_len(file_size: u64) -> u64 {
    if file_size <= 6 {
        file_size
    } else {
        6
    }
}

/// Precheck for `PageReader::ensure_parquet`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetEnsureAction {
    AlreadyOpen,
    SkipArrow,
    Detect,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AlreadyOpen <==> has_parquet,
        out is SkipArrow <==> !has_parquet && has_opened,
        out is Detect <==> !has_parquet && !has_opened,
))]
pub fn parquet_ensure_action(has_parquet: bool, has_opened: bool) -> ParquetEnsureAction {
    if has_parquet {
        ParquetEnsureAction::AlreadyOpen
    } else if has_opened {
        ParquetEnsureAction::SkipArrow
    } else {
        ParquetEnsureAction::Detect
    }
}

/// Validates that a page directory's file size matches the published data size when known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match published_size {
            Some(pub_sz) => out <==> pub_sz == file_size,
            None => out,
        },
))]
pub fn directory_length_valid(published_size: Option<u64>, file_size: u64) -> bool {
    match published_size {
        Some(pub_sz) => pub_sz == file_size,
        None => true,
    }
}

/// Decoded page cache lookup/publication requires both a page digest and a published object digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_page_digest && has_published_digest,
))]
pub fn page_cache_reusable(has_page_digest: bool, has_published_digest: bool) -> bool {
    has_page_digest && has_published_digest
}

/// Wire bytes are copied into a standalone buffer iff the decoded page will be published to cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> reusable && has_lease,
))]
pub fn cache_owns_buffer(reusable: bool, has_lease: bool) -> bool {
    reusable && has_lease
}

/// Admission predicate for caching a decoded compact point directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_digest && has_lease && cache_limit > 0 && cache_bytes <= cache_limit,
))]
pub fn point_cache_admitted(
    cache_limit: usize,
    cache_bytes: usize,
    has_digest: bool,
    has_lease: bool,
) -> bool {
    has_digest && has_lease && cache_limit > 0 && cache_bytes <= cache_limit
}

/// Checks whether a metadata file's length admits the decoded metadata cache fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> cache_limit > 0 && length_bytes <= cache_limit,
))]
pub fn keyed_metadata_cacheable(cache_limit: usize, length_bytes: usize) -> bool {
    cache_limit > 0 && length_bytes <= cache_limit
}

/// Saturating memory charge for a cached `KeyedTrie` metadata entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ({
            let base = if decoded_bytes >= length_bytes { decoded_bytes } else { length_bytes };
            out >= base && out >= pages_bytes
                && (base + pages_bytes <= usize::MAX ==> out == base + pages_bytes)
                && (base + pages_bytes > usize::MAX ==> out == usize::MAX)
        }),
))]
pub fn metadata_charge_bytes(
    decoded_bytes: usize,
    length_bytes: usize,
    pages_bytes: usize,
) -> usize {
    let base = if decoded_bytes >= length_bytes {
        decoded_bytes
    } else {
        length_bytes
    };
    if usize::MAX - base < pages_bytes {
        usize::MAX
    } else {
        base + pages_bytes
    }
}

/// Slot state for an erasure audit row check.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseSlotKind {
    None,
    Erased,
    Tombstone,
}

/// Whether a row in a persisted page still holds data that an erase must remove.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        slot_kind is None ==> !out,
        slot_kind is Erased ==> (out <==> !op_is_erase),
        slot_kind is Tombstone ==> (out <==> !op_is_erase && (!op_is_delete || holds_evidence)),
))]
pub fn erased_row_held(
    slot_kind: EraseSlotKind,
    op_is_erase: bool,
    op_is_delete: bool,
    holds_evidence: bool,
) -> bool {
    match slot_kind {
        EraseSlotKind::None => false,
        EraseSlotKind::Erased => !op_is_erase,
        EraseSlotKind::Tombstone => !op_is_erase && (!op_is_delete || holds_evidence),
    }
}

/// Page routing mode for `erased_pages_of`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErasedRouteMode {
    ParquetAll,
    RoutedIndex,
    UnroutedAll,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ParquetAll <==> is_parquet,
        out is RoutedIndex <==> !is_parquet && routed,
        out is UnroutedAll <==> !is_parquet && !routed,
))]
pub fn erased_route_mode(is_parquet: bool, routed: bool) -> ErasedRouteMode {
    if is_parquet {
        ErasedRouteMode::ParquetAll
    } else if routed {
        ErasedRouteMode::RoutedIndex
    } else {
        ErasedRouteMode::UnroutedAll
    }
}

/// Projection mode for `held_versions_of`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeldVersionMode {
    PostingId,
    UnitColumns,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PostingId <==> is_units_index,
        out is UnitColumns <==> !is_units_index,
))]
pub fn held_version_mode(is_units_index: bool) -> HeldVersionMode {
    if is_units_index {
        HeldVersionMode::PostingId
    } else {
        HeldVersionMode::UnitColumns
    }
}

/// Whether `NewerOfRow::may_take` allows a merge to drop the next row of a level-0 page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_iid && prev_erased) || (same_iid && prev_same_time) || valid_empty || at_max_time,
))]
pub fn merge_row_taken(
    same_iid: bool,
    prev_erased: bool,
    prev_same_time: bool,
    valid_empty: bool,
    at_max_time: bool,
) -> bool {
    (same_iid && prev_erased) || (same_iid && prev_same_time) || valid_empty || at_max_time
}

/// Whether `first_refused_row` skips cell inspection for a row that a merge would not index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !indexed || cap_hides || below_drop || l0_taken || !mask_retains,
))]
pub fn refused_row_skip(
    indexed: bool,
    cap_hides: bool,
    below_drop: bool,
    l0_taken: bool,
    mask_retains: bool,
) -> bool {
    !indexed || cap_hides || below_drop || l0_taken || !mask_retains
}

/// Whether a routed scan consults physical membership blocks before decoding data pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_point_selection && has_membership,
))]
pub fn selection_uses_membership(is_point_selection: bool, has_membership: bool) -> bool {
    is_point_selection && has_membership
}

/// Validates a decoded data page's row count against its published leaf row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match published_rows {
            Some(expected) => out <==> expected == actual_rows,
            None => out,
        },
))]
pub fn routed_row_count_matches(published_rows: Option<usize>, actual_rows: usize) -> bool {
    match published_rows {
        Some(expected) => expected == actual_rows,
        None => true,
    }
}

/// Whether a metadata leaf records only puts (`_id` count equals `_system_from` count).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match (id_count, system_from_count) {
            (Some(ids), Some(sys)) => ids == sys,
            _ => false,
        },
))]
pub fn page_is_puts_only(id_count: Option<u64>, system_from_count: Option<u64>) -> bool {
    match (id_count, system_from_count) {
        (Some(ids), Some(sys)) => ids == sys,
        _ => false,
    }
}

/// Whether a projected Arrow batch must rebind its columns to avoid over-reporting wire capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_put_columns && array_mem_bytes > charge_bytes,
))]
pub fn projected_needs_rebind(
    is_put_columns: bool,
    array_mem_bytes: usize,
    charge_bytes: usize,
) -> bool {
    is_put_columns && array_mem_bytes > charge_bytes
}

/// Maximum of an Arrow buffer's capacity and logical length for unique allocation accounting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= capacity && out >= len,
        out == capacity || out == len,
))]
pub fn unique_buffer_size(capacity: usize, len: usize) -> usize {
    if capacity >= len {
        capacity
    } else {
        len
    }
}

/// Whether a metadata file requires a page directory (known metadata size and not Parquet).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_metadata_size && !is_parquet,
))]
pub fn requires_page_directory(has_metadata_size: bool, is_parquet: bool) -> bool {
    has_metadata_size && !is_parquet
}

/// Whether a sorted block meets an interval. `within` judges its first key at or above the lower end, and is none where every key lies below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> within == Some(true),
))]
pub(super) fn block_meets(within: Option<bool>) -> bool {
    match within { Some(within) => within, None => false }
}

/// Keys may be searched by halves only where their order was verified.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if sorted { keys } else { None }),
))]
pub(super) fn searchable_keys<K>(sorted: bool, keys: Option<K>) -> Option<K> {
    if sorted { keys } else { None }
}

/// Point and scan decodes of the same columns carry different reservation bounds.
pub(super) enum ProjectionKind {
    Full,
    PointColumns,
    ScanColumns,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        kind is Full ==> out == 1,
        kind is PointColumns ==> out == 2,
        kind is ScanColumns ==> out == 3,
))]
pub(super) fn projection_tag(kind: ProjectionKind) -> u8 {
    match kind {
        ProjectionKind::Full => 0x01,
        ProjectionKind::PointColumns => 0x02,
        ProjectionKind::ScanColumns => 0x03,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> leased && same_projection && same_page && same_object,
))]
pub(super) fn resident_page_hit(leased: bool, same_projection: bool, same_page: bool, same_object: bool) -> bool {
    leased && same_projection && same_page && same_object
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> bytes > limit,
))]
pub(super) fn scan_copy_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}
