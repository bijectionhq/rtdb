//! Pure Verus-verified drop-expiry, backoff-indexing, deadline-queue, config-validation,
//! and reporter-outcome decisions for `cell-due/src/due_runner.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/cell-due` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action taken by `Deadlines::schedule` when comparing a new instant against an existing slot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeadlineScheduleAction {
    KeepCurrent,
    Replace,
    Insert,
}

/// Validation outcome for `DueRunnerConfig::new`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReportApplyVerdict {
    Ok,
    Contended,
}

/// Computes `unreadable_by_micros.saturating_add(retry_micros)` for non-negative `retry_micros`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        retry_micros >= 0,
    ensures
        (unreadable_by_micros <= i64::MAX - retry_micros) ==> (out == unreadable_by_micros + retry_micros),
        (unreadable_by_micros > i64::MAX - retry_micros) ==> (out == i64::MAX),
        out >= unreadable_by_micros,
))]
pub fn drop_retained_through(unreadable_by_micros: i64, retry_micros: i64) -> i64 {
    if unreadable_by_micros <= i64::MAX - retry_micros {
        unreadable_by_micros + retry_micros
    } else {
        i64::MAX
    }
}

/// Computes `retained_through.div_euclid(1_000).saturating_add(1)` without signed overflow across all `i64`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out as int - 1) * 1_000 <= retained_through as int,
        (retained_through as int) < (out as int) * 1_000,
))]
pub fn drop_expiry_millis(retained_through: i64) -> i64 {
    if retained_through >= 0 {
        ((retained_through as u64) / 1_000) as i64 + 1
    } else {
        let mag = (-(retained_through as i128)) as u64;
        let q = (mag / 1_000) as i64;
        let r = mag % 1_000;
        if r == 0 { -q + 1 } else { -q }
    }
}

/// Computes the flat counter slot `kind_index * num_buckets + bucket` with proven upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(idx =>
    requires
        num_buckets > 0,
        bucket < num_buckets,
        (kind_index as int) * (num_buckets as int) + (num_buckets as int) <= usize::MAX as int,
    ensures
        idx == kind_index * num_buckets + bucket,
        (idx as int) < (kind_index as int) * (num_buckets as int) + (num_buckets as int),
))]
pub fn failure_counter_index(kind_index: usize, num_buckets: usize, bucket: usize) -> usize {
    kind_index * num_buckets + bucket
}

/// Decides whether `Deadlines::schedule` keeps the current earlier slot, replaces it, or inserts fresh.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (has_current && current_le_at) ==> (action is KeepCurrent),
        (has_current && !current_le_at) ==> (action is Replace),
        !has_current ==> (action is Insert),
))]
pub fn deadline_schedule_action(has_current: bool, current_le_at: bool) -> DeadlineScheduleAction {
    if has_current {
        if current_le_at {
            DeadlineScheduleAction::KeepCurrent
        } else {
            DeadlineScheduleAction::Replace
        }
    } else {
        DeadlineScheduleAction::Insert
    }
}

/// Classifies an `ApplyReportOutcome` into `Ok` (`Applied` or `Ignored`) vs `Contended`.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    ensures
        (is_applied || is_ignored) ==> (verdict is Ok),
        (!is_applied && !is_ignored) ==> (verdict is Contended),
))]
pub fn report_apply_verdict(is_applied: bool, is_ignored: bool) -> ReportApplyVerdict {
    if is_applied || is_ignored {
        ReportApplyVerdict::Ok
    } else {
        ReportApplyVerdict::Contended
    }
}

/// Clamps `max_attempts` to at least `1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        (value == 0) ==> (out == 1),
        (value > 0) ==> (out == value),
))]
pub fn clamp_min_one_u32(value: u32) -> u32 {
    if value == 0 { 1 } else { value }
}

/// Clamps `max_wake_concurrency` to at least `1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        (value == 0) ==> (out == 1),
        (value > 0) ==> (out == value),
))]
pub fn clamp_min_one_usize(value: usize) -> usize {
    if value == 0 { 1 } else { value }
}

/// Clamps a millisecond `u128` duration into signed `i64` (`i64::MAX` on overflow).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        (ms <= i64::MAX as u128) ==> (out as u128 == ms),
        (ms > i64::MAX as u128) ==> (out == i64::MAX),
))]
pub fn clamp_millis(ms: u128) -> i64 {
    if ms <= i64::MAX as u128 { ms as i64 } else { i64::MAX }
}

/// Clamps a retry-duration microsecond `u128` into signed `i64` (`i64::MAX` on overflow).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        (us <= i64::MAX as u128) ==> (out as u128 == us),
        (us > i64::MAX as u128) ==> (out == i64::MAX),
))]
pub fn clamp_micros_i64(us: u128) -> i64 {
    if us <= i64::MAX as u128 { us as i64 } else { i64::MAX }
}

/// Whether `until_wall` observed the wall clock jump backwards while sleeping.
#[cfg_attr(verus_keep_ghost, verus_spec(backwards =>
    ensures
        backwards == (woke < now),
))]
pub fn wall_clock_went_backwards(woke: i64, now: i64) -> bool {
    woke < now
}

/// Whether a due invitation's scheduled instant `due_at` is ready to fire at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(ready =>
    ensures
        ready == (due_at <= now),
))]
pub fn due_is_ready(due_at: i64, now: i64) -> bool {
    due_at <= now
}

/// Whether a reported follow-up or hold-close due names the expected issuer database.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (expected == actual),
))]
pub fn due_issuer_matches(expected: u128, actual: u128) -> bool {
    expected == actual
}

/// Whether `row_deadlines_ended` has any stored timers or fired records to check against the head.
#[cfg_attr(verus_keep_ghost, verus_spec(has_work =>
    ensures
        has_work == (!stored_empty || !recorded_empty),
))]
pub fn row_deadlines_ended_has_work(stored_empty: bool, recorded_empty: bool) -> bool {
    !stored_empty || !recorded_empty
}

/// Whether `until_wall` must sleep (`nap > 0`) vs return immediately (`nap == 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(should_sleep =>
    ensures
        should_sleep == (nap != 0),
))]
pub fn until_wall_should_sleep(nap: i64) -> bool {
    nap != 0
}
