//! Pure verified state-decision, memory-accounting, and page-bound steps for `catalog/pages/root.rs`.
//!
//! Covers root memory accounting, schema-catalog byte attribution, empty schema-page gating,
//! paged register upper bounds, head-section presence classification, table OID uniqueness,
//! page-shift bounds, delta-base validation, head child-count checks, and next-OID defaults.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Decode exactly the bytes of a complete, nonempty image.
/// A delta that borrows any slice from the base has no complete image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match image {
        Some(bytes) if bytes@.len() > 0 => Some(bytes),
        _ => None,
    },
))]
pub(super) fn schema_payload_step(image: Option<&[u8]>) -> Option<&[u8]> {
    match image {
        Some(bytes) if !bytes.is_empty() => Some(bytes),
        _ => None,
    }
}

/// There is no empty slice, and a short slice must finish the image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (slot < count && 0 < bytes <= width && (bytes == width || slot + 1 == count)),
))]
pub fn schema_extent(slot: usize, count: usize, bytes: usize, width: usize) -> bool {
    slot < count && bytes != 0 && bytes <= width && (slot + 1 == count || bytes == width)
}

/// The caller has already checked the tail. No prefix is allocated until the whole image fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> full as int * width as int + tail as int <= limit as int,
    out matches Some(size) ==> size as int == full as int * width as int + tail as int,
))]
pub fn schema_image_size(full: usize, width: usize, tail: usize, limit: usize) -> Option<usize> {
    let prefix = match full.checked_mul(width) { Some(bytes) => bytes, None => return None };
    match prefix.checked_add(tail) {
        Some(size) if size <= limit => Some(size),
        _ => None,
    }
}

/// Saturating `usize` addition for root memory and page-weight totals.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (acc as int + delta as int <= usize::MAX as int)
            ==> out as int == acc as int + delta as int,
        (acc as int + delta as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn saturating_add_usize(acc: usize, delta: usize) -> usize {
    if delta <= usize::MAX - acc {
        acc + delta
    } else {
        usize::MAX
    }
}

/// Saturating total memory held by a root image (`head + schema + stats`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (head as int + schema as int + stats as int <= usize::MAX as int)
            ==> out as int == head as int + schema as int + stats as int,
        (head as int + schema as int + stats as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn held_root_bytes(head: usize, schema: usize, stats: usize) -> usize {
    let first = saturating_add_usize(head, schema);
    saturating_add_usize(first, stats)
}

/// Saturating subtraction isolating catalog schema bytes from embedded register bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        schema_bytes >= register_bytes ==> out as int == schema_bytes as int - register_bytes as int,
        schema_bytes < register_bytes ==> out == 0usize,
))]
pub fn schema_catalog_bytes(schema_bytes: usize, register_bytes: usize) -> usize {
    if schema_bytes >= register_bytes {
        schema_bytes - register_bytes
    } else {
        0
    }
}

/// Whether a `SchemaPage` holds no tables, registers, definitions, index declarations, or placements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tables_empty && registers_empty && defs_empty && decls_empty && placements_empty),
))]
pub fn schema_page_is_empty(
    tables_empty: bool,
    registers_empty: bool,
    defs_empty: bool,
    decls_empty: bool,
    placements_empty: bool,
) -> bool {
    tables_empty && registers_empty && defs_empty && decls_empty && placements_empty
}

/// Saturating upper bound on paged checkpoint register bytes (`page_count * page_width`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (page_count as int * page_width as int <= usize::MAX as int)
            ==> out as int == page_count as int * page_width as int,
        (page_count as int * page_width as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn paged_register_bound(page_count: usize, page_width: usize) -> usize {
    match page_count.checked_mul(page_width) {
        Some(v) => v,
        None => usize::MAX,
    }
}

/// Classification of the `(head.bytes, schema.registers)` pair when opening a root's head sections.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadSectionsState {
    Empty,
    MissingHead,
    Present,
}

/// Classifies whether head sections are absent, corrupt (schema registers without top-page head), or present.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> (head_empty && schema_registers_empty),
        out is MissingHead <==> (head_empty && !schema_registers_empty),
        out is Present <==> !head_empty,
))]
pub fn head_sections_state(head_empty: bool, schema_registers_empty: bool) -> HeadSectionsState {
    if head_empty {
        if schema_registers_empty {
            HeadSectionsState::Empty
        } else {
            HeadSectionsState::MissingHead
        }
    } else {
        HeadSectionsState::Present
    }
}

/// Whether all table entries in a schema page carry distinct OIDs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct_count == total_count),
))]
pub fn oids_are_unique(distinct_count: usize, total_count: usize) -> bool {
    distinct_count == total_count
}

/// Whether a catalog page-shift lower bound lies at or below the current `next_page`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (since_next_page <= end),
))]
pub fn shift_start_valid(since_next_page: u64, end: u64) -> bool {
    since_next_page <= end
}

/// Whether a catalog page shift is a no-op (`shift == 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (shift == 0u64),
))]
pub fn shift_is_noop(shift: u64) -> bool {
    shift == 0
}

/// Whether a catalog delta starts from an earlier image of the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_db && since_next_page <= self_next_page),
))]
pub fn delta_base_valid(same_db: bool, since_next_page: u64, self_next_page: u64) -> bool {
    same_db && since_next_page <= self_next_page
}

/// Whether the top page's checkpoint register child count matches the expected page count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pages_len == expected_count),
))]
pub fn head_child_count_matches(pages_len: usize, expected_count: usize) -> bool {
    pages_len == expected_count
}

/// Encodes `TableCatalog::next_oid` into a `SchemaPage`, saturating exhausted OIDs to `u32::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        next_oid matches Some(v) ==> out == v,
        next_oid is None ==> out == u32::MAX,
))]
pub fn schema_next_oid_or_max(next_oid: Option<u32>) -> u32 {
    match next_oid {
        Some(v) => v,
        None => u32::MAX,
    }
}

/// The published cut must name a page and the base may reach, but never exceed, the allocation frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (representable && base <= next_page),
))]
pub(super) fn publication_bounds_step(base: u64, next_page: u64, representable: bool) -> bool {
    base <= next_page && representable
}

/// Only matching digests release the candidate.
/// An unsealed sketch cannot reproduce the image, but every other comparison error survives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match comparison {
        Ok(same) => Ok(if same { Some(candidate) } else { None }),
        Err((unsealed, error)) => if unsealed { Ok(None) } else { Err(error) },
    },
))]
pub(super) fn publication_candidate_step<T, E>(comparison: Result<bool, (bool, E)>, candidate: T) -> Result<Option<T>, E> {
    match comparison {
        Ok(true) => Ok(Some(candidate)),
        Ok(false) | Err((true, _)) => Ok(None),
        Err((false, error)) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn publication_requires_a_representable_cut_and_an_allocated_base() {
        assert!(super::publication_bounds_step(5, 5, true));
        assert!(!super::publication_bounds_step(6, 5, true));
        assert!(!super::publication_bounds_step(4, 5, false));
    }

    #[test]
    fn only_unsealed_sketches_turn_a_comparison_error_into_a_miss() {
        let select = |comparison| super::publication_candidate_step(comparison, 17);
        assert_eq!(select(Ok(true)), Ok(Some(17)));
        assert_eq!(select(Ok(false)), Ok(None));
        assert_eq!(select(Err((true, 23))), Ok(None));
        assert_eq!(select(Err((false, 23))), Err(23));
    }

    #[test]
    fn only_a_complete_nonempty_schema_is_decoded() {
        assert_eq!(super::schema_payload_step(None), None);
        assert_eq!(super::schema_payload_step(Some(&[])), None);
        assert_eq!(super::schema_payload_step(Some(&[1, 2])), Some([1, 2].as_slice()));
    }
}

/// Use the node budget when opening a bounded head. Detached catalogs use the read cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match node { Some(memory) => memory, None => cache },
))]
pub(super) fn series_memory<'a, T>(node: Option<&'a T>, cache: &'a T) -> &'a T {
    match node {
        Some(memory) => memory,
        None => cache,
    }
}

/// An absent head or omitted cold register denotes an empty index. Decode failures survive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded {
        None => Ok(empty),
        Some(Ok(None)) => Ok(empty),
        Some(Ok(Some(index))) => Ok(index),
        Some(Err(error)) => Err(error),
    },
))]
pub(super) fn cold_index<T, E>(decoded: Option<Result<Option<T>, E>>, empty: T) -> Result<T, E> {
    match decoded {
        Some(Ok(Some(index))) => Ok(index),
        Some(Err(error)) => Err(error),
        None | Some(Ok(None)) => Ok(empty),
    }
}
