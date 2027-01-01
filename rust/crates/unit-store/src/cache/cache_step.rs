//! Pure verified decision steps and state machines for `rtdb-unit-store::cache`.
//!
//! Covers cache-lease partial-allocation detection, checked subslice range bounds,
//! checked byte-range length extraction, decoded-lease pool scoping and publication
//! gating, scan timing microsecond flooring, small-scan classification, latency and
//! throughput sample clamping, EWMA smoothing, adaptive merge-gap calculation,
//! logical-pool equality, and known-range validation.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/unit-store` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Byte-length threshold below which a scan sample updates latency instead of throughput (64 KiB).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const SMALL_SCAN_BYTES: usize = 64 * 1024;
/// Minimum clamped latency estimate in microseconds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_LATENCY_MICROS: u64 = 50;
/// Maximum clamped latency estimate in microseconds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_LATENCY_MICROS: u64 = 200_000;
/// Minimum denominator in microseconds when estimating transfer rate.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_RATE_DENOM_MICROS: u64 = 100;
/// Minimum clamped throughput estimate in bytes per millisecond.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_BYTES_PER_MS: u64 = 1024;
/// Maximum clamped throughput estimate in bytes per millisecond.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_BYTES_PER_MS: u64 = 512 * 1024;
/// Minimum clamped scan merge gap in bytes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_MERGE_GAP_BYTES: u64 = 8192;
/// Maximum clamped scan merge gap in bytes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_MERGE_GAP_BYTES: u64 = 256 * 1024;

/// Whether a cache lease covers strictly less than its retained allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (slice_len != alloc_len),
))]
pub fn is_partial_slice(slice_len: usize, alloc_len: usize) -> bool {
    slice_len != alloc_len
}

/// Computes absolute subslice bounds `(start, end)` within a parent slice `[base_start, base_start + base_len]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires base_start <= usize::MAX - base_len,
    ensures
        out matches Some((s, e)) ==> (
            req_start <= req_end
            && req_end <= base_len
            && s == base_start + req_start
            && e == base_start + req_end
            && s <= e
        ),
        out is None ==> (req_start > req_end || req_end > base_len),
))]
pub fn subslice_bounds(
    base_start: usize,
    base_len: usize,
    req_start: usize,
    req_end: usize,
) -> Option<(usize, usize)> {
    if req_start > req_end || req_end > base_len {
        return None;
    }
    Some((base_start + req_start, base_start + req_end))
}

/// Validates `start <= end <= limit` and returns `end - start` as `usize` when it fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(n) ==> (
            start <= end
            && end <= limit
            && n as u64 == end - start
        ),
        out is None ==> (start > end || end > limit || (end - start) > usize::MAX as u64),
))]
pub fn checked_range_length(start: u64, end: u64, limit: u64) -> Option<usize> {
    if start > end || end > limit {
        return None;
    }
    let bytes = end - start;
    if bytes <= usize::MAX as u64 {
        Some(bytes as usize)
    } else {
        None
    }
}

/// Whether a decoded lease belongs to the queried pool, object unit, and cache budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_pool && same_unit && same_budget),
))]
pub fn decoded_lease_here(same_pool: bool, same_unit: bool, same_budget: bool) -> bool {
    same_pool && same_unit && same_budget
}

/// Whether a decoded lease should publish into the pool cache (admitted and expiry callback armed).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (admitted && expiry_armed),
))]
pub fn decoded_lease_should_publish(admitted: bool, expiry_armed: bool) -> bool {
    admitted && expiry_armed
}

/// Floors an elapsed scan duration in microseconds to at least 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1u64,
        micros >= 1u64 ==> out == micros,
        micros == 0u64 ==> out == 1u64,
))]
pub fn scan_micros_floor(micros: u64) -> u64 {
    if micros >= 1 {
        micros
    } else {
        1
    }
}

/// Whether a scan sample length falls in the small-read latency bucket (`<= 64 KiB`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len <= SMALL_SCAN_BYTES,
))]
pub fn is_small_scan_sample(len: usize) -> bool {
    len <= SMALL_SCAN_BYTES
}

/// Clamps a small-read latency observation to `[50, 200_000]` microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= MIN_LATENCY_MICROS && out <= MAX_LATENCY_MICROS,
        micros < MIN_LATENCY_MICROS ==> out == MIN_LATENCY_MICROS,
        micros > MAX_LATENCY_MICROS ==> out == MAX_LATENCY_MICROS,
        (micros >= MIN_LATENCY_MICROS && micros <= MAX_LATENCY_MICROS) ==> out == micros,
))]
pub fn clamp_latency_sample(micros: u64) -> u64 {
    if micros < MIN_LATENCY_MICROS {
        MIN_LATENCY_MICROS
    } else if micros > MAX_LATENCY_MICROS {
        MAX_LATENCY_MICROS
    } else {
        micros
    }
}

/// Computes and clamps a large-read throughput sample in bytes per millisecond to `[1024, 512 KiB]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= MIN_BYTES_PER_MS && out <= MAX_BYTES_PER_MS,
))]
pub fn scan_rate_sample(len: u64, micros: u64, latency: u64) -> u64 {
    let numer: u64 = if len <= u64::MAX / 1000 {
        len * 1000
    } else {
        u64::MAX
    };
    let transfer_micros: u64 = if micros > latency {
        micros - latency
    } else {
        0
    };
    let denom: u64 = if transfer_micros >= MIN_RATE_DENOM_MICROS {
        transfer_micros
    } else {
        MIN_RATE_DENOM_MICROS
    };
    let rate = numer / denom;
    if rate < MIN_BYTES_PER_MS {
        MIN_BYTES_PER_MS
    } else if rate > MAX_BYTES_PER_MS {
        MAX_BYTES_PER_MS
    } else {
        rate
    }
}

/// Computes one 7/8-1/8 exponentially weighted moving average update without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == (old as int * 7 + sample as int) / 8,
        (old <= sample) ==> (old <= out && out <= sample),
        (sample <= old) ==> (sample <= out && out <= old),
))]
pub fn ewma_step(old: u64, sample: u64) -> u64 {
    let weighted: u128 = (old as u128) * 7u128 + (sample as u128);
    (weighted / 8u128) as u64
}

/// Computes the adaptive scan merge gap clamped to `[8 KiB, 256 KiB]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= MIN_MERGE_GAP_BYTES && out <= MAX_MERGE_GAP_BYTES,
))]
pub fn merge_gap_bytes(latency_micros: u64, bytes_per_ms: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((latency_micros as int) * (bytes_per_ms as int) <= (u64::MAX as int) * (u64::MAX as int))
            by (nonlinear_arith)
            requires
                0 <= latency_micros as int <= u64::MAX as int,
                0 <= bytes_per_ms as int <= u64::MAX as int;
    }
    let raw: u128 = ((latency_micros as u128) * (bytes_per_ms as u128)) / 2000u128;
    if raw < MIN_MERGE_GAP_BYTES as u128 {
        MIN_MERGE_GAP_BYTES
    } else if raw > MAX_MERGE_GAP_BYTES as u128 {
        MAX_MERGE_GAP_BYTES
    } else {
        raw as u64
    }
}

/// Whether two `BufferPool` views refer to the same logical pool (same id and shared budget).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_id && same_budget),
))]
pub fn same_logical_pool(same_id: bool, same_budget: bool) -> bool {
    same_id && same_budget
}

/// Whether a known-length scan range `[start, end)` lies within `[0, length]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= end && end <= length),
))]
pub fn scan_known_range_valid(start: u64, end: u64, length: u64) -> bool {
    start <= end && end <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if elapsed > u64::MAX { u64::MAX } else { elapsed as u64 },
))]
pub(crate) fn elapsed_micros(elapsed: u128) -> u64 {
    if elapsed > u64::MAX as u128 { u64::MAX } else { elapsed as u64 }
}
