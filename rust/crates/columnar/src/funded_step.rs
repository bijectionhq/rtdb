//! Pure verified state-decision and capacity-accounting steps for `funded.rs`.
//!
//! Covers empty-allocation gates, aligned-block byte bounds, backing-buffer
//! classification, run-end emptiness, relayout shared/new buffer classification,
//! descriptor/capacity arithmetic, schema width parity, column insert/replace
//! bounds, and sole-owner selection.
//!
//! `verification/verus/w9_ffcb_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Logical length and reserved capacity use the same saturating conversion to bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    count * width <= usize::MAX ==> out == count * width,
    count * width > usize::MAX ==> out == usize::MAX,
))]
pub fn allocation_bytes(count: usize, width: usize) -> usize {
    count.saturating_mul(width)
}

/// Add the charge of a previously unseen owner without wrapping the reported total.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    total + charge <= usize::MAX ==> out == total + charge,
    total + charge > usize::MAX ==> out == usize::MAX,
))]
pub fn retained_total(total: usize, charge: usize) -> usize {
    total.saturating_add(charge)
}

/// Each backed buffer contributes one descriptor even when its allocation is shared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    count < usize::MAX ==> out == count + 1,
    count == usize::MAX ==> out == usize::MAX,
))]
pub fn next_buffer_count(count: usize) -> usize {
    count.saturating_add(1)
}

/// Settlement must refuse a sum of distinct new capacities that cannot fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> total + capacity <= usize::MAX,
    out matches Some(bytes) ==> bytes == total + capacity,
))]
pub fn add_new_capacity(total: usize, capacity: usize) -> Option<usize> {
    total.checked_add(capacity)
}

/// A transport column shares the owner only if its traversal appended a buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> before < after,
))]
pub fn transport_has_backing(before: usize, after: usize) -> bool {
    after > before
}

/// A union keeps the owners of its own buffers as they are only where no child brings another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> child_owners == 0,
))]
pub fn keeps_shared_owners(child_owners: usize) -> bool {
    child_owners == 0
}

/// Whether a frozen allocation has zero logical or charged bytes and therefore needs no owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (byte_len == 0usize || charged_bytes == 0usize),
))]
pub fn allocation_is_empty(byte_len: usize, charged_bytes: usize) -> bool {
    byte_len == 0 || charged_bytes == 0
}

/// A nonempty frozen view retains the full capacity charge, including unused bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (byte_len != 0 && capacity * width != 0),
    out matches Some(charge) ==> charge == if capacity * width <= usize::MAX {
        capacity * width
    } else {
        usize::MAX as int
    },
))]
pub fn freeze_charge(byte_len: usize, capacity: usize, width: usize) -> Option<usize> {
    let charge = allocation_bytes(capacity, width);
    if allocation_is_empty(byte_len, charge) {
        None
    } else {
        Some(charge)
    }
}

/// Whether `byte_len` stays within the initialized bytes of an aligned block vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (byte_len <= allocated_bytes),
))]
pub fn aligned_block_bytes_valid(byte_len: usize, allocated_bytes: usize) -> bool {
    byte_len <= allocated_bytes
}

/// Returns the exact requested prefix only when the borrowed blocks cover it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (64 * block_count <= usize::MAX && len <= 64 * block_count),
    out matches Some(bytes) ==> bytes == len && bytes <= 64 * block_count,
))]
pub fn aligned_prefix_len(block_count: usize, len: usize) -> Option<usize> {
    let Some(initialized) = block_count.checked_mul(64) else { return None };
    if aligned_block_bytes_valid(len, initialized) {
        Some(len)
    } else {
        None
    }
}

/// Whether an Arrow buffer carries non-zero heap backing capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (capacity != 0usize),
))]
pub fn buffer_has_backing(capacity: usize) -> bool {
    capacity != 0
}

/// Whether a run-end array has zero runs and therefore logical length zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (run_len == 0usize),
))]
pub fn run_array_is_empty(run_len: usize) -> bool {
    run_len == 0
}

/// Whether a relayout buffer is pass-through shared with its source array.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (share_all || in_source),
))]
pub fn relayout_buffer_shared(share_all: bool, in_source: bool) -> bool {
    share_all || in_source
}

/// Descriptor-only memory overhead `array_bytes - buffer_bytes` (saturating at zero).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        array_bytes >= buffer_bytes ==> out as int == array_bytes as int - buffer_bytes as int,
        array_bytes < buffer_bytes ==> out == 0usize,
))]
pub fn relayout_descriptors_bytes(array_bytes: usize, buffer_bytes: usize) -> usize {
    if array_bytes >= buffer_bytes {
        array_bytes - buffer_bytes
    } else {
        0
    }
}

/// Retains the larger capacity seen for a base pointer among newly allocated relayout buffers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= current && out >= candidate,
        out == current || out == candidate,
))]
pub fn relayout_max_capacity(current: usize, candidate: usize) -> usize {
    if candidate > current {
        candidate
    } else {
        current
    }
}

/// Whether relayout produced any backing buffers (shared or new) that must be wrapped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!shared_empty || !new_empty),
))]
pub fn relayout_has_any_buffers(shared_empty: bool, new_empty: bool) -> bool {
    !shared_empty || !new_empty
}

/// Whether shared relayout buffers need a newly adopted owner from `source_reservation`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!shared_empty && source_owners_empty),
))]
pub fn relayout_needs_shared_owner(shared_empty: bool, source_owners_empty: bool) -> bool {
    !shared_empty && source_owners_empty
}

/// Whether relayout preserves `source_owners` on the resulting column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!source_owners_empty && (share_all || !source_bases_empty)),
))]
pub fn relayout_keep_source_owners(
    source_owners_empty: bool,
    share_all: bool,
    source_bases_empty: bool,
) -> bool {
    !source_owners_empty && (share_all || !source_bases_empty)
}

/// Whether a `FundedBatch`'s schema field count matches its column vector length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (schema_len == col_len),
))]
pub fn schema_width_matches(schema_len: usize, col_len: usize) -> bool {
    schema_len == col_len
}

/// Whether inserting a column at `index` with `col_len` rows is valid for `(num_cols, num_rows)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index <= num_cols && col_len == num_rows),
))]
pub fn insert_column_valid(
    index: usize,
    num_cols: usize,
    col_len: usize,
    num_rows: usize,
) -> bool {
    index <= num_cols && col_len == num_rows
}

/// Whether replacing a column at `index` with `col_len` rows is valid for `(num_cols, num_rows)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index < num_cols && col_len == num_rows),
))]
pub fn replace_column_valid(
    index: usize,
    num_cols: usize,
    col_len: usize,
    num_rows: usize,
) -> bool {
    index < num_cols && col_len == num_rows
}

/// Ownership multiplicity of a `FundedColumn` when querying its sole adopted reservation.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SoleOwnerKind {
    Empty,
    Sole,
    Multiple,
}

/// Classifies the owner count of a column for `sole_adopted_reservation`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> (count == 0usize),
        out is Sole <==> (count == 1usize),
        out is Multiple <==> (count > 1usize),
))]
pub fn sole_owner_kind(count: usize) -> SoleOwnerKind {
    if count == 0 {
        SoleOwnerKind::Empty
    } else if count == 1 {
        SoleOwnerKind::Sole
    } else {
        SoleOwnerKind::Multiple
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!inherits && !allocated),
))]
pub(crate) fn missing_relayout_owner(inherits: bool, allocated: bool) -> bool {
    !inherits && !allocated
}

#[test]
fn only_fresh_buffers_require_a_new_owner() {
    assert!(missing_relayout_owner(false, false));
    assert!(!missing_relayout_owner(true, false));
    assert!(!missing_relayout_owner(false, true));
}
