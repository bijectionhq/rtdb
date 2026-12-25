//! Pure Verus-verified state machines and decision rules for `effects/src/deterministic.rs`:
//! occurrence matching, site-filter conjunction, half-open fault windows, PPM policy bucket
//! selection, fragment/duration clamping, fault-plan emptiness, and ddmin sequence reduction bounds.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/effects` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bucket chosen by `CallPolicy::sample` for a PRNG roll in `[0, PPM_SCALE)`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SampledCallKind {
    Refuse,
    LoseAck,
    CorruptBytes,
    GrayDelay,
    Delay,
    Proceed,
}

/// Bucket chosen by `StreamPolicy::sample` for a PRNG roll in `[0, PPM_SCALE)`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SampledStreamKind {
    Sever,
    Delay,
    Fragment,
    Proceed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_add_u32(a: u32, b: u32) -> u32 {
    if a <= u32::MAX - b { (a + b) as u32 } else { u32::MAX }
}

} // verus!

/// Overflow-safe saturating u32 addition used for cumulative PPM thresholds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_u32(a, b),
        out >= a && out >= b,
))]
pub fn saturating_add_u32(a: u32, b: u32) -> u32 {
    if a <= u32::MAX - b { a + b } else { u32::MAX }
}

/// Whether an occurrence filter (`None` = Every, `Some(target)` = At(target)) matches `seen`.
#[cfg_attr(verus_keep_ghost, verus_spec(matched =>
    ensures
        (at is None) ==> matched,
        (at matches Some(target)) ==> (matched == (seen == target)),
))]
pub fn occurrence_matches(at: Option<usize>, seen: usize) -> bool {
    match at {
        None => true,
        Some(target) => seen == target,
    }
}

/// Whether all four site-filter dimensions match a boundary invocation.
#[cfg_attr(verus_keep_ghost, verus_spec(matched =>
    ensures
        matched == (process_ok && domain_ok && operation_ok && detail_ok),
))]
pub fn site_filter_matches(
    process_ok: bool,
    domain_ok: bool,
    operation_ok: bool,
    detail_ok: bool,
) -> bool {
    process_ok && domain_ok && operation_ok && detail_ok
}

/// Whether a half-open virtual-time fault window `[start_micros, end_micros)` is active at `tick_micros`.
#[cfg_attr(verus_keep_ghost, verus_spec(active =>
    ensures
        active == (tick_micros >= start_micros && tick_micros < end_micros),
        (start_micros >= end_micros) ==> !active,
))]
pub fn window_active_at(tick_micros: u128, start_micros: u128, end_micros: u128) -> bool {
    tick_micros >= start_micros && tick_micros < end_micros
}

/// Clamps a stream fragment range `[min_bytes, max_bytes]` so `1 <= lo <= hi`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        1 <= out.0 && out.0 <= out.1,
        (min_bytes >= 1) ==> (out.0 == min_bytes),
        (min_bytes == 0) ==> (out.0 == 1),
        (max_bytes >= out.0) ==> (out.1 == max_bytes),
        (max_bytes < out.0) ==> (out.1 == out.0),
))]
pub fn clamp_fragment_bounds(min_bytes: usize, max_bytes: usize) -> (usize, usize) {
    let lo = if min_bytes == 0 { 1 } else { min_bytes };
    let hi = if max_bytes >= lo { max_bytes } else { lo };
    (lo, hi)
}

/// Samples a `CallPolicy` fault bucket in strict priority order:
/// `Refuse` (when an anomaly is configured) -> `LoseAck` -> `CorruptBytes` -> `GrayDelay` -> `Delay` -> `Proceed`.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        ({
            let refuse_end = if has_refuse { refuse_ppm } else { 0u32 };
            let lose_end = sat_add_u32(refuse_end, lose_ack_ppm);
            let corrupt_end = sat_add_u32(lose_end, corrupt_ppm);
            let gray_end = sat_add_u32(corrupt_end, gray_delay_ppm);
            let delay_end = sat_add_u32(gray_end, delay_ppm);
            &&& (roll < refuse_end) ==> (kind is Refuse)
            &&& (!has_refuse) ==> !(kind is Refuse)
            &&& (roll >= refuse_end && roll < lose_end) ==> (kind is LoseAck)
            &&& (roll >= lose_end && roll < corrupt_end) ==> (kind is CorruptBytes)
            &&& (roll >= corrupt_end && roll < gray_end) ==> (kind is GrayDelay)
            &&& (roll >= gray_end && roll < delay_end) ==> (kind is Delay)
            &&& (roll >= delay_end) ==> (kind is Proceed)
        }),
))]
pub fn sample_call_policy(
    roll: u32,
    has_refuse: bool,
    refuse_ppm: u32,
    lose_ack_ppm: u32,
    corrupt_ppm: u32,
    gray_delay_ppm: u32,
    delay_ppm: u32,
) -> SampledCallKind {
    let refuse_end = if has_refuse { refuse_ppm } else { 0 };
    if roll < refuse_end {
        return SampledCallKind::Refuse;
    }
    let lose_end = saturating_add_u32(refuse_end, lose_ack_ppm);
    if roll < lose_end {
        return SampledCallKind::LoseAck;
    }
    let corrupt_end = saturating_add_u32(lose_end, corrupt_ppm);
    if roll < corrupt_end {
        return SampledCallKind::CorruptBytes;
    }
    let gray_end = saturating_add_u32(corrupt_end, gray_delay_ppm);
    if roll < gray_end {
        return SampledCallKind::GrayDelay;
    }
    let delay_end = saturating_add_u32(gray_end, delay_ppm);
    if roll < delay_end {
        return SampledCallKind::Delay;
    }
    SampledCallKind::Proceed
}

/// Samples a `StreamPolicy` fault bucket in strict priority order:
/// `Sever` -> `Delay` -> `Fragment` -> `Proceed`.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        ({
            let delay_end = sat_add_u32(sever_ppm, delay_ppm);
            let frag_end = sat_add_u32(delay_end, fragment_ppm);
            &&& (roll < sever_ppm) ==> (kind is Sever)
            &&& (roll >= sever_ppm && roll < delay_end) ==> (kind is Delay)
            &&& (roll >= delay_end && roll < frag_end) ==> (kind is Fragment)
            &&& (roll >= frag_end) ==> (kind is Proceed)
        }),
))]
pub fn sample_stream_policy(
    roll: u32,
    sever_ppm: u32,
    delay_ppm: u32,
    fragment_ppm: u32,
) -> SampledStreamKind {
    if roll < sever_ppm {
        return SampledStreamKind::Sever;
    }
    let delay_end = saturating_add_u32(sever_ppm, delay_ppm);
    if roll < delay_end {
        return SampledStreamKind::Delay;
    }
    let frag_end = saturating_add_u32(delay_end, fragment_ppm);
    if roll < frag_end {
        return SampledStreamKind::Fragment;
    }
    SampledStreamKind::Proceed
}

/// Whether `DynamicFaults` carries no policies or windows.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (call_policies == 0 && stream_policies == 0 && call_windows == 0 && stream_windows == 0),
))]
pub fn dynamic_faults_is_empty(
    call_policies: usize,
    stream_policies: usize,
    call_windows: usize,
    stream_windows: usize,
) -> bool {
    call_policies == 0 && stream_policies == 0 && call_windows == 0 && stream_windows == 0
}

/// Whether `FaultPlan` carries no static rules or dynamic faults.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (call_rules == 0 && stream_rules == 0 && dynamic_empty),
))]
pub fn fault_plan_is_empty(
    call_rules: usize,
    stream_rules: usize,
    dynamic_empty: bool,
) -> bool {
    call_rules == 0 && stream_rules == 0 && dynamic_empty
}

/// Computes partition boundary `i` when splitting `len` steps into `parts` balanced chunks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        parts > 0,
        parts <= len,
        i <= parts,
    ensures
        out <= len,
        (i == 0) ==> (out == 0),
        (i == parts) ==> (out == len),
))]
pub fn ddmin_boundary(len: usize, parts: usize, i: usize) -> usize {
    let width = len / parts;
    let extra = len % parts;
    let rem = if i < extra { i } else { extra };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(parts * width + extra == len) by (nonlinear_arith)
            requires parts > 0, width == len / parts, extra == len % parts;
        assert(i * width <= parts * width) by (nonlinear_arith)
            requires i <= parts, width >= 0;
        assert(extra < parts) by (nonlinear_arith)
            requires parts > 0, extra == len % parts;
        assert(rem <= extra);
        if i == 0 {
            assert(i * width == 0) by (nonlinear_arith) requires i == 0;
        }
        if i == parts {
            assert(rem == extra);
        }
    }
    i * width + rem
}

/// Doubles the ddmin granularity `parts`, clamped to `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    requires
        parts > 0,
        parts <= len,
    ensures
        parts <= next && next <= len,
        (parts <= len / 2) ==> (next == parts * 2),
        (parts > len / 2) ==> (next == len),
))]
pub fn ddmin_next_parts(parts: usize, len: usize) -> usize {
    if parts <= len / 2 { parts * 2 } else { len }
}

/// Splits a ddmin bucket of `width >= 2` into two positive halves `(left, right)` with `left >= right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        width >= 2,
    ensures
        out.0 + out.1 == width,
        out.0 >= out.1,
        out.1 >= 1,
        out.0 < width,
))]
pub fn ddmin_bisect(width: usize) -> (usize, usize) {
    let left = width / 2 + width % 2;
    let right = width - left;
    (left, right)
}

/// Whether a hierarchical ddmin run has exhausted a positive `max_trials` budget.
#[cfg_attr(verus_keep_ghost, verus_spec(exhausted =>
    ensures
        exhausted == (max_trials != 0 && trials >= max_trials),
))]
pub fn ddmin_trials_exhausted(max_trials: usize, trials: usize) -> bool {
    max_trials != 0 && trials >= max_trials
}
