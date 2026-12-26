//! Pure verified validation, range-narrowing, and state-classification steps for `history/snapshots.rs`.
//!
//! Covers fork-cap index narrowing and restore partition validation, raised-floor field pairing,
//! reflected ancestor erase ordering, kept-count validation, definition history monotonicity,
//! domain partitioning rules, staged side-index owner bounds, and decimal/time bit-width narrowing.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Converts a fork-cap slice index into `u32` for bitemporal extension encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> v as int == index as int && index <= u32::MAX as usize,
        out is None ==> index > u32::MAX as usize,
))]
pub fn cap_index_u32(index: usize) -> Option<u32> {
    if index <= u32::MAX as usize {
        Some(index as u32)
    } else {
        None
    }
}

/// Whether a lineage snapshot's restore-cap prefix count lies in bounds and carries no bitemporal valid times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (restore_count <= total_caps && !restore_has_valid_time),
))]
pub fn restore_cap_count_valid(
    restore_count: usize,
    total_caps: usize,
    restore_has_valid_time: bool,
) -> bool {
    restore_count <= total_caps && !restore_has_valid_time
}

/// Classification of the optional `(raised_position, raised_time)` pair in a retention snapshot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RaisedFloorState {
    Absent,
    Complete,
    Partial,
}

/// Classifies whether a retention snapshot's raised-floor fields are both absent, both present, or mismatched.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Absent <==> (!has_position && !has_time),
        out is Complete <==> (has_position && has_time),
        out is Partial <==> (has_position != has_time),
))]
pub fn raised_floor_fields_state(has_position: bool, has_time: bool) -> RaisedFloorState {
    if has_position && has_time {
        RaisedFloorState::Complete
    } else if !has_position && !has_time {
        RaisedFloorState::Absent
    } else {
        RaisedFloorState::Partial
    }
}

/// Whether an applied ancestor erase records a non-zero receiver reflection version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reflected != 0u64),
))]
pub fn reflected_version_valid(reflected: u64) -> bool {
    reflected != 0
}

/// Whether two adjacent reflected ancestor erase entries strictly ascend in key and never regress in reflection version for the same issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (earlier_lt_next && (!same_issuer || earlier_reflected <= next_reflected)),
))]
pub fn applied_erase_ascending(
    earlier_lt_next: bool,
    same_issuer: bool,
    earlier_reflected: u64,
    next_reflected: u64,
) -> bool {
    earlier_lt_next && (!same_issuer || earlier_reflected <= next_reflected)
}

/// Whether a kept-count record carries unsupported origin extension fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_origin_shard || has_origin_version),
))]
pub fn kept_count_has_unsupported_origin(
    has_origin_shard: bool,
    has_origin_version: bool,
) -> bool {
    has_origin_shard || has_origin_version
}

/// Whether a kept-count record is non-empty (`rows > 0`) and not a duplicate entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows != 0u64 && !was_duplicate),
))]
pub fn kept_count_rows_valid(rows: u64, was_duplicate: bool) -> bool {
    rows != 0 && !was_duplicate
}

/// Whether a table's definition history is non-empty and sorted by basis order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_empty && is_sorted),
))]
pub fn definition_history_valid(is_empty: bool, is_sorted: bool) -> bool {
    !is_empty && is_sorted
}

/// Whether a domain declaration's partitioning flag agrees with its partition columns list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (partitioned || columns_empty),
))]
pub fn domain_partition_valid(partitioned: bool, columns_empty: bool) -> bool {
    partitioned || columns_empty
}

/// Whether a staged side-index lease owner fits within the maximum owner byte budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner_len <= max_len),
))]
pub fn stage_owner_len_valid(owner_len: usize, max_len: usize) -> bool {
    owner_len <= max_len
}

/// Narrows a decoded decimal scalar bit width from `u32` to `u16` when in range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(w) ==> w as int == width as int && width <= u16::MAX as u32,
        out is None ==> width > u16::MAX as u32,
))]
pub fn decimal_bit_width_u16(width: u32) -> Option<u16> {
    if width <= u16::MAX as u32 {
        Some(width as u16)
    } else {
        None
    }
}

/// Narrows a decoded time scalar bit width from `u32` to `u8` when in range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(w) ==> w as int == width as int && width <= u8::MAX as u32,
        out is None ==> width > u8::MAX as u32,
))]
pub fn time_bit_width_u8(width: u32) -> Option<u8> {
    if width <= u8::MAX as u32 {
        Some(width as u8)
    } else {
        None
    }
}
