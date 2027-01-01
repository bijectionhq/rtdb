//! Bloom probe completion, cell hashing and radix bucket transitions.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn exhausted(consumed: int, length: int) -> bool {
        length - consumed == 0
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exhausted(consumed as int, length as int),
))]
pub(crate) fn bitmap_complete(consumed: u64, length: u64) -> bool {
    consumed == length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (positions >= 1024),
))]
pub(crate) fn use_radix(positions: usize) -> bool {
    positions >= 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match hashes { Some(pair) => pair, None => (0i32, 0i32) },
))]
pub(crate) fn cell_probes(hashes: Option<(i32, i32)>) -> (i32, i32) {
    match hashes {
        Some(pair) => pair,
        None => (0, 0),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if exhausted(0, remaining as int) { Some(marked) } else { None },
))]
pub(crate) fn probe_result(remaining: usize, marked: bool) -> Option<bool> {
    if remaining == 0 { Some(marked) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bits == declared),
))]
pub(crate) fn cardinality_matches(bits: usize, declared: usize) -> bool {
    bits == declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires remaining <= length,
    ensures out as int + remaining as int == length as int,
))]
pub(crate) fn probe_offset(length: usize, remaining: usize) -> usize {
    length - remaining
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift < 32,
    ensures out == ((position >> shift) & mask),
))]
pub(crate) fn radix_bucket(position: u32, shift: u32, mask: u32) -> u32 {
    (position >> shift) & mask
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start as int + count as int <= usize::MAX as int,
    ensures out as int == start as int + count as int,
))]
pub(crate) fn bucket_end(start: usize, count: usize) -> usize {
    start + count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset < usize::MAX,
    ensures out as int == offset as int + 1,
))]
pub(crate) fn advance_bucket(offset: usize) -> usize {
    offset + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type || canonical),
))]
pub(crate) fn can_hash_physical(same_type: bool, canonical: bool) -> bool {
    same_type || canonical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if rows as int * probes as int <= usize::MAX as int { rows as int * probes as int } else { usize::MAX as int },
))]
pub(crate) fn initial_places(rows: usize, probes: usize) -> usize {
    rows.saturating_mul(probes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pending as int + added as int <= limit as int),
))]
pub(crate) fn fits_sparse(pending: usize, added: usize, limit: usize) -> bool {
    match pending.checked_add(added) { Some(total) => total <= limit, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((present && !repeated) || (!present && !saw_null)),
))]
pub(crate) fn mark_cell(present: bool, repeated: bool, saw_null: bool) -> bool {
    if present { !repeated } else { !saw_null }
}

#[cfg(test)]
#[test]
fn sparse_budget_includes_the_last_slot_and_rejects_overflow() {
    assert_eq!(initial_places(usize::MAX, 5), usize::MAX);
    assert!(fits_sparse(5, 5, 10));
    assert!(!fits_sparse(6, 5, 10));
    assert!(!fits_sparse(usize::MAX, 1, usize::MAX));
}
