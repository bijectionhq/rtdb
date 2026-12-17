//! The one lapse law of a leased claim (`spec/reclamation.allium` `ClaimEnd`) and the
//! X-7 lease and expiry margin algebra (Phase 7 Lane 04, consuming Lane 03's `ClockBounds`).
//!
//! A claim stops protecting only on a durable end record, on a declared-loss succession, or on this lapse: a
//! keeper-witnessed true-time lower bound on now at or past the claim's deadline. Silence never ends a claim, so with
//! no witness the claim holds, and a node's clock or a batch's system time is never a witness. History pins, cursor
//! holds, scoped holds, adapter receipts, publication keys, and retry horizons lapse here.
//! `rtdb_reclaim::kernel_step::retention_hold_step` states the same law for a dropped database's hold over plain
//! integers, because its proof mount imports nothing; the two must agree (PROOF-TASKS "One lapse law").

use std::time::Duration;

use crate::timestamp::Timestamp;

/// Default X-7 maximum amount (µs) an honest keeper's signed time may lag true UTC (`ClockBounds::DEFAULT.max_behind_us`).
pub const DEFAULT_MAX_BEHIND_US: u64 = 500_000;

/// Default X-7 maximum amount (µs) an honest keeper's signed time may lead true UTC (`ClockBounds::DEFAULT.max_ahead_us`):
/// 500 ms host clock dispersion plus 1 s restarted-keeper reservation.
pub const DEFAULT_MAX_AHEAD_US: u64 = 1_500_000;

/// Default X-7 monotonic/boot clock rate tolerance in parts per million (`ClockBounds::DEFAULT.max_rate_ppm`).
pub const DEFAULT_MAX_RATE_PPM: u32 = 500;

/// Timer quantization margin (µs) reserved alongside rate drift, matching `logkeeper_law::LEASE_PRECISION_US`.
pub const LEASE_PRECISION_US: u64 = 1_000;

/// Whether the lease ending at `deadline` has lapsed under `witnessed_lo`, the greatest true-time-safe keeper-witnessed
/// lower bound on now (`earliest_end_us <= t_end`) the caller holds.
pub fn lapsed(deadline: Timestamp, witnessed_lo: Option<Timestamp>) -> bool {
    witnessed_lo.is_some_and(|lo| lo >= deadline)
}

/// Converts a raw folded keeper lower bound `raw_lower` into a true-time-safe lower bound by subtracting the X-7
/// `max_ahead_us` envelope (`saturating_sub`). Do NOT apply this to an already-widened `rtdb_log::Witnessed::lower()`.
pub fn safe_folded_lower(raw_lower: Timestamp, max_ahead_us: u64) -> Timestamp {
    let delta = i64::try_from(max_ahead_us).unwrap_or(i64::MAX);
    Timestamp(raw_lower.0.saturating_sub(delta))
}

/// Whether `deadline` has lapsed under a **raw** folded keeper lower bound `raw_lower` after subtracting `max_ahead_us`.
/// Silence (`None`) never lapses.
pub fn lapsed_with_margin(deadline: Timestamp, raw_lower: Option<Timestamp>, max_ahead_us: u64) -> bool {
    lapsed(deadline, raw_lower.map(|lo| safe_folded_lower(lo, max_ahead_us)))
}

/// Effective true-time-safe retry floor derived from a database's folded `witnessed_lo` under `max_ahead_us`:
/// shared by admission (`admit_key`) and reclamation (`maintenance`, quiet files, redacted receipts, Control bindings).
pub fn effective_retry_floor(folded_witnessed_lo: Option<Timestamp>, max_ahead_us: u64) -> Option<Timestamp> {
    folded_witnessed_lo.map(|lo| safe_folded_lower(lo, max_ahead_us))
}

/// The deadline of a lease taken at `start` for `duration`, saturating at the end of time.
pub fn deadline(start: Timestamp, duration: Duration) -> Timestamp {
    let micros = i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
    Timestamp(start.0.saturating_add(micros))
}

/// Inflates a local monotonic/boot clock duration `duration` by `max_rate_ppm` plus [`LEASE_PRECISION_US`]:
/// `ceil(duration_us * 1_000_000 / (1_000_000 - max_rate_ppm)) + LEASE_PRECISION_US`, saturating at `u64::MAX` µs.
/// Invalid `max_rate_ppm >= 1_000_000` fails closed to `Duration::from_micros(u64::MAX)`.
pub fn rate_inflated(duration: Duration, max_rate_ppm: u32) -> Duration {
    if max_rate_ppm >= 1_000_000 {
        return Duration::from_micros(u64::MAX);
    }
    let whole = duration.as_micros() + u128::from(duration.subsec_nanos() % 1_000 != 0);
    let denom = 1_000_000u128 - u128::from(max_rate_ppm);
    let inflated = whole
        .checked_mul(1_000_000u128)
        .map(|num| num / denom + u128::from(num % denom != 0))
        .and_then(|ceil| u64::try_from(ceil).ok())
        .unwrap_or(u64::MAX);
    Duration::from_micros(inflated.saturating_add(LEASE_PRECISION_US))
}

/// Overflow-checked expiry deadline for a local-clock lease of `duration` started at or before true-time upper bound
/// `start_upper` (`t_begin <= start_upper`): adds `rate_inflated(duration, max_rate_ppm)` to `start_upper`.
pub fn deadline_with_rate_margin(start_upper: Timestamp, duration: Duration, max_rate_ppm: u32) -> Option<Timestamp> {
    let wait = rate_inflated(duration, max_rate_ppm);
    let delta = i64::try_from(wait.as_micros()).ok()?;
    start_upper.0.checked_add(delta).map(Timestamp)
}

/// Whether a lease holder whose confirmed lease runs for `lease` still safely excludes any successor `elapsed`
/// monotonic/boot time after the local send of its last confirmed claim or renewal, reserving two-sided rate drift
/// (`2 * max_rate_ppm`), [`LEASE_PRECISION_US`], and `skew_budget`. Immune to host wall-clock backwards jumps.
pub fn holder_lease_holds(elapsed: Duration, lease: Duration, skew_budget: Duration, max_rate_ppm: u32) -> bool {
    let two_rate = max_rate_ppm.saturating_mul(2);
    if two_rate >= 1_000_000 {
        return false;
    }
    let micros = |duration: Duration, up: bool| {
        let whole = duration.as_micros() + u128::from(up && duration.subsec_nanos() % 1_000 != 0);
        u64::try_from(whole).unwrap_or(u64::MAX)
    };
    let lease_us = micros(lease, false);
    let skew_us = micros(skew_budget, true);
    let worst_elapsed_us = micros(rate_inflated(elapsed, two_rate), true);
    worst_elapsed_us < lease_us && skew_us < lease_us - worst_elapsed_us
}

/// Progress-side check (strictly separated from safety): whether a pre-expiry renewal warning window `notice` strictly
/// exceeds the X-7 uncertainty band (`max_behind_us + max_ahead_us`) plus `min_renewal_budget`.
pub fn renewal_notice_sufficient(
    notice: Duration,
    max_behind_us: u64,
    max_ahead_us: u64,
    min_renewal_budget: Duration,
) -> bool {
    let notice_us = u64::try_from(notice.as_micros()).unwrap_or(u64::MAX);
    let min_budget_us = u64::try_from(
        min_renewal_budget.as_micros() + u128::from(min_renewal_budget.subsec_nanos() % 1_000 != 0),
    )
    .unwrap_or(u64::MAX);
    max_behind_us
        .checked_add(max_ahead_us)
        .and_then(|band| band.checked_add(min_budget_us))
        .is_some_and(|required| notice_us > required)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_witnessed_lower_bound_at_or_past_the_deadline_lapses_a_claim() {
        assert!(!lapsed(Timestamp(10), None), "silence never lapses a claim");
        assert!(!lapsed(Timestamp(10), Some(Timestamp(9))));
        assert!(lapsed(Timestamp(10), Some(Timestamp(10))));
        assert!(lapsed(Timestamp(10), Some(Timestamp(11))));
    }

    #[test]
    fn a_lease_deadline_saturates_at_the_end_of_time() {
        assert_eq!(deadline(Timestamp(5), Duration::from_micros(3)), Timestamp(8));
        assert_eq!(deadline(Timestamp(i64::MAX - 1), Duration::from_secs(1)), Timestamp(i64::MAX));
        assert_eq!(deadline(Timestamp(0), Duration::MAX), Timestamp(i64::MAX));
    }

    #[test]
    fn raw_folded_lower_subtracts_max_ahead_margin_before_lapsing() {
        let deadline = Timestamp(10_000_000);
        assert!(!lapsed_with_margin(deadline, None, DEFAULT_MAX_AHEAD_US));
        // Raw keeper lower bound at deadline is still within the 1.5s ahead margin: does not lapse.
        assert!(!lapsed_with_margin(deadline, Some(deadline), DEFAULT_MAX_AHEAD_US));
        assert!(!lapsed_with_margin(
            deadline,
            Some(Timestamp(deadline.0 + DEFAULT_MAX_AHEAD_US as i64 - 1)),
            DEFAULT_MAX_AHEAD_US,
        ));
        assert!(lapsed_with_margin(
            deadline,
            Some(Timestamp(deadline.0 + DEFAULT_MAX_AHEAD_US as i64)),
            DEFAULT_MAX_AHEAD_US,
        ));
    }

    #[test]
    fn rate_inflated_covers_slow_boot_clock_and_timer_precision() {
        // 600s at 500 ppm slow => ceil(600_000_000 * 1_000_000 / 999_500) + 1_000 = 600_301_151 µs
        assert_eq!(rate_inflated(Duration::from_secs(600), DEFAULT_MAX_RATE_PPM), Duration::from_micros(600_301_151));
        assert_eq!(
            deadline_with_rate_margin(Timestamp(1_000_000), Duration::from_secs(600), DEFAULT_MAX_RATE_PPM),
            Some(Timestamp(601_301_151)),
        );
        assert_eq!(deadline_with_rate_margin(Timestamp(i64::MAX), Duration::from_secs(1), DEFAULT_MAX_RATE_PPM), None);
        assert_eq!(rate_inflated(Duration::from_secs(1), 1_000_000), Duration::from_micros(u64::MAX));
    }

    #[test]
    fn holder_lease_holds_reserves_skew_budget_and_two_sided_rate_drift() {
        let lease = Duration::from_secs(60);
        let skew = Duration::from_secs(30);
        assert!(holder_lease_holds(Duration::ZERO, lease, skew, DEFAULT_MAX_RATE_PPM));
        assert!(holder_lease_holds(Duration::from_millis(29_960), lease, skew, DEFAULT_MAX_RATE_PPM));
        assert!(!holder_lease_holds(Duration::from_secs(30), lease, skew, DEFAULT_MAX_RATE_PPM));
        assert!(!holder_lease_holds(Duration::ZERO, lease, lease, DEFAULT_MAX_RATE_PPM));
        assert!(!holder_lease_holds(Duration::ZERO, lease, Duration::ZERO, 500_000));
    }

    #[test]
    fn renewal_notice_separates_progress_margin_from_uncertainty_band() {
        assert!(renewal_notice_sufficient(
            Duration::from_secs(60),
            DEFAULT_MAX_BEHIND_US,
            DEFAULT_MAX_AHEAD_US,
            Duration::from_secs(10),
        ));
        assert!(!renewal_notice_sufficient(
            Duration::from_secs(2),
            DEFAULT_MAX_BEHIND_US,
            DEFAULT_MAX_AHEAD_US,
            Duration::ZERO,
        ));
    }
}
