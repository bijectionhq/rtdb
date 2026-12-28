//! Pure verified bounds, capacity, and comparison steps for `ordered.rs`.
//!
//! Covers `StructFields::table_bytes_bound` checked arithmetic, non-empty capacity
//! and pop-first slot guards, sort/comparison short-circuiting, and map equality steps.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/storage-encoding` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Computes the checked entry-vector allocation `capacity * (entry_size + hash_size)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == capacity as int * (entry_size as int + hash_size as int),
        out is None ==> (entry_size as int + hash_size as int > usize::MAX as int)
            || (capacity as int * (entry_size as int + hash_size as int) > usize::MAX as int),
))]
pub fn entry_bytes(capacity: usize, entry_size: usize, hash_size: usize) -> Option<usize> {
    let stride = match entry_size.checked_add(hash_size) {
        Some(v) => v,
        None => return None,
    };
    capacity.checked_mul(stride)
}

/// Computes the pre-power-of-two hash bucket count `(capacity * 8) / 7 + 1` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(buckets) ==> buckets as int == ((capacity as int * 8) / 7) + 1,
        out is None ==> (capacity as int * 8 > usize::MAX as int)
            || (((capacity as int * 8) / 7) + 1 > usize::MAX as int),
))]
pub fn load_factor_buckets(capacity: usize) -> Option<usize> {
    let scaled = match capacity.checked_mul(8) {
        Some(v) => v,
        None => return None,
    };
    let div = scaled / 7;
    div.checked_add(1)
}

/// Computes the checked hash-index allocation `buckets * (slot_size + 1) + 16`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == buckets as int * (slot_size as int + 1) + 16,
        out is None ==> (slot_size as int + 1 > usize::MAX as int)
            || (buckets as int * (slot_size as int + 1) > usize::MAX as int)
            || (buckets as int * (slot_size as int + 1) + 16 > usize::MAX as int),
))]
pub fn index_table_bytes(buckets: usize, slot_size: usize) -> Option<usize> {
    let per_bucket = match slot_size.checked_add(1) {
        Some(v) => v,
        None => return None,
    };
    let table = match buckets.checked_mul(per_bucket) {
        Some(v) => v,
        None => return None,
    };
    table.checked_add(16)
}

/// Computes the checked total map allocation `entries + index + header_size`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == entries as int + index as int + header_size as int,
        out is None ==> entries as int + index as int + header_size as int > usize::MAX as int,
))]
pub fn total_table_bytes(entries: usize, index: usize, header_size: usize) -> Option<usize> {
    let body = match entries.checked_add(index) {
        Some(v) => v,
        None => return None,
    };
    body.checked_add(header_size)
}

/// Whether two map-like collections have the same entry count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_len == right_len),
))]
pub fn maps_same_len(left_len: usize, right_len: usize) -> bool {
    left_len == right_len
}

/// Whether a collection has a first slot at index `0` to pop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len > 0usize),
))]
pub fn has_first_slot(len: usize) -> bool {
    len > 0
}

/// Whether a requested initial capacity requires pre-allocating slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (capacity > 0usize),
))]
pub fn capacity_nonzero(capacity: usize) -> bool {
    capacity > 0
}

/// Whether appending another ordered map transfers at least one entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (other_len > 0usize),
))]
pub fn append_transfers_entries(other_len: usize) -> bool {
    other_len > 0
}

/// Whether a collected entry vector has at least two elements and requires sorting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len > 1usize),
))]
pub fn sorted_needs_sort(len: usize) -> bool {
    len > 1
}

/// Whether an entry hash vector has at least two hashes and requires canonical sorting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len > 1usize),
))]
pub fn hash_needs_sort(len: usize) -> bool {
    len > 1
}

/// Whether a looked-up entry exists and equals the expected value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (found && values_equal),
))]
pub fn entry_value_matches(found: bool, values_equal: bool) -> bool {
    found && values_equal
}

/// Whether comparing two ordered collections requires sorting non-empty entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_len > 0usize || right_len > 0usize),
))]
pub fn cmp_requires_ordering(left_len: usize, right_len: usize) -> bool {
    left_len > 0 || right_len > 0
}
