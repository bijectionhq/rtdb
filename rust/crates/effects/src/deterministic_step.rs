//! Pure Verus-verified state machines and decision rules for `effects/src/deterministic.rs`:
//! occurrence matching, site-filter conjunction, half-open fault windows, PPM policy bucket
//! selection, fragment/duration clamping, and fault-plan emptiness.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/effects` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bucket chosen by `CallPolicy::sample` for a PRNG roll in `[0, PPM_SCALE)`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SampledCallKind {
    Refuse,
    LoseAck,
    CorruptBytes,
    GrayDelay,
    Delay,
    Proceed,
}

/// Bucket chosen by `StreamPolicy::sample` for a PRNG roll in `[0, PPM_SCALE)`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
        at matches Some(target) ==> (matched == (seen == target)),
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

/// Post-delay effect for a consulted call.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallEffect {
    Proceed,
    LoseAck,
    CorruptBytes,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum CallPlan<D, A> {
    Complete(CallEffect),
    Wait(D),
    Refuse(A),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match plan {
    CallPlan::Complete(effect) => out == (None::<D>, Result::<CallEffect, A>::Ok(effect)),
    CallPlan::Wait(delay) => out == (Some(delay), Result::<CallEffect, A>::Ok(CallEffect::Proceed)),
    CallPlan::Refuse(error) => out == (None::<D>, Result::<CallEffect, A>::Err(error)),
}))]
pub(crate) fn finish_call<D, A>(plan: CallPlan<D, A>) -> (Option<D>, Result<CallEffect, A>) {
    match plan {
        CallPlan::Complete(effect) => (None, Ok(effect)),
        CallPlan::Wait(delay) => (Some(delay), Ok(CallEffect::Proceed)),
        CallPlan::Refuse(error) => (None, Err(error)),
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum StreamPlan<D> {
    Proceed,
    Delay(D),
    Sever,
    Fragment(usize),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 == (plan is Sever),
    out.0 == match plan { StreamPlan::Delay(d) => Some(d), _ => None },
))]
pub(crate) fn finish_stream<D>(plan: StreamPlan<D>) -> (Option<D>, bool) {
    match plan {
        StreamPlan::Delay(d) => (Some(d), false),
        StreamPlan::Sever => (None, true),
        StreamPlan::Proceed | StreamPlan::Fragment(_) => (None, false),
    }
}

/// A policy that allows progress leaves later matching policies eligible.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if proceeds { None } else { Some(sample) },
))]
pub(crate) fn intervention<T>(sample: T, proceeds: bool) -> Option<T> {
    if proceeds { None } else { Some(sample) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match explicit {
    Some(rule) => out == Some(rule),
    None => out == partition,
}))]
pub(crate) fn static_fault<T>(explicit: Option<T>, partition: Option<T>) -> Option<T> {
    match explicit { Some(rule) => Some(rule), None => partition }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (active && matches_site),
))]
pub(crate) fn applies(active: bool, matches_site: bool) -> bool {
    active && matches_site
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match kind {
    SampledCallKind::GrayDelay => out == CallPlan::<D, A>::Wait(gray),
    SampledCallKind::Delay => out == CallPlan::<D, A>::Wait(normal),
    SampledCallKind::Refuse => match refusal {
        Some(error) => out == CallPlan::<D, A>::Refuse(error),
        None => out == CallPlan::<D, A>::Complete(CallEffect::Proceed),
    },
    SampledCallKind::LoseAck => out == CallPlan::<D, A>::Complete(CallEffect::LoseAck),
    SampledCallKind::CorruptBytes => out == CallPlan::<D, A>::Complete(CallEffect::CorruptBytes),
    SampledCallKind::Proceed => out == CallPlan::<D, A>::Complete(CallEffect::Proceed),
}))]
pub(crate) fn call_bucket<D, A>(kind: SampledCallKind, refusal: Option<A>, normal: D, gray: D) -> CallPlan<D, A> {
    match kind {
        SampledCallKind::GrayDelay => CallPlan::Wait(gray),
        SampledCallKind::Delay => CallPlan::Wait(normal),
        SampledCallKind::Refuse => match refusal {
            Some(error) => CallPlan::Refuse(error),
            None => CallPlan::Complete(CallEffect::Proceed),
        },
        SampledCallKind::LoseAck => CallPlan::Complete(CallEffect::LoseAck),
        SampledCallKind::CorruptBytes => CallPlan::Complete(CallEffect::CorruptBytes),
        SampledCallKind::Proceed => CallPlan::Complete(CallEffect::Proceed),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires span < u64::MAX,
    ensures out as int == (draw as int) % (span as int + 1), out <= span,
))]
pub(crate) fn fragment_offset(draw: u64, span: u64) -> u64 {
    draw % (span + 1)
}
