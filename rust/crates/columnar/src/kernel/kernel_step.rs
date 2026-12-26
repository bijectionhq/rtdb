//! Allocation ownership, row admission and checked Arrow kernel bounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn held(row: int, length: usize) -> bool {
    0 <= row < length
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (capacity != 0 && !inherited),
))]
pub(crate) fn charge_buffer(capacity: usize, inherited: bool) -> bool {
    capacity != 0 && !inherited
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= left && out >= right && (out == left || out == right),
))]
pub(crate) fn backing_bound(left: usize, right: usize) -> usize {
    if left > right { left } else { right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (used <= reserved),
))]
pub(crate) fn within_reservation(used: usize, reserved: usize) -> bool {
    used <= reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held(row as int, length),
))]
pub(crate) fn row_held(row: usize, length: usize) -> bool {
    row < length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (forall|i: int| 0 <= i < indices@.len() ==> (#[trigger] indices@[i]) < length),
))]
pub(crate) fn indices_held(indices: &[u32], length: usize) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= indices@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] indices@[i]) < length,
        decreases indices@.len() - at,
    ))]
    while at < indices.len() {
        if !row_held(indices[at] as usize, length) { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == rows),
))]
pub(crate) fn all_missing(nulls: usize, rows: usize) -> bool {
    nulls == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures rows <= 8 * out && 8 * out < rows + 8,
))]
pub(crate) fn bitmap_bytes(rows: usize) -> usize {
    if rows % 8 == 0 { rows / 8 } else { rows / 8 + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if (rows + 1) * 8 + 64 > usize::MAX { usize::MAX as int } else { (rows + 1) * 8 + 64 },
))]
pub(crate) fn take_offsets(rows: usize) -> usize {
    rows.saturating_add(1).saturating_mul(8).saturating_add(64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pair_bytes > 0,
    ensures match out {
        Some(n) => n as int == rows * pair_bytes,
        None => rows * pair_bytes > usize::MAX,
    },
))]
pub(crate) fn run_scratch(rows: usize, pair_bytes: usize) -> Option<usize> {
    rows.checked_mul(pair_bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_null && scalar),
))]
pub(crate) fn scalar_run_bound(is_null: bool, scalar: bool) -> bool {
    !is_null && scalar
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous != Some(current)),
))]
pub(crate) fn starts_run(previous: Option<usize>, current: usize) -> bool {
    match previous {
        None => true,
        Some(last) => last != current,
    }
}
