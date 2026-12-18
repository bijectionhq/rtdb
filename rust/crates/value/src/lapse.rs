//! The one lapse law of a leased claim (`spec/reclamation.allium` `ClaimEnd`) and the
//! X-7 lease and expiry margin algebra (Phase 7 Lane 04, consuming Lane 03's `ClockBounds`).
//!
//! A claim stops protecting only on a durable end record, on a declared-loss succession, or on this lapse: a
//! keeper-witnessed true-time lower bound on now at or past the claim's deadline. Silence never ends a claim, so with
//! no witness the claim holds, and a node's clock or a batch's system time is never a witness. History pins, cursor
//! holds, scoped holds, adapter receipts, publication keys, and retry horizons lapse here.
//! `rtdb_reclaim::kernel_step::retention_hold_step` states the same law for a dropped database's hold over plain
//! integers, because its proof mount imports nothing; the two must agree (PROOF-TASKS "One lapse law").
//!
//! Every scalar rule here is Logkeeper's (`logkeeper_law::lease`, `logkeeper_law::clock`), the one copy of each X-7
//! lease and clock judgment (Kernel8 lane 01, C15-02). This module only converts RTDB's [`Timestamp`] and
//! [`Duration`] to microseconds and delegates: `Timestamp(t)` is `t` µs, elapsed times and budgets round up to whole
//! microseconds, and a lease length or notice window rounds down, so no conversion lengthens a lease.

use std::time::Duration;

use crate::timestamp::Timestamp;

pub use logkeeper_law::{DEFAULT_MAX_AHEAD_US, DEFAULT_MAX_BEHIND_US, DEFAULT_MAX_RATE_PPM, LEASE_PRECISION_US};

/// `duration` in whole microseconds, rounded up; a duration past `u64::MAX` µs saturates.
fn micros_up(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros() + u128::from(duration.subsec_nanos() % 1_000 != 0)).unwrap_or(u64::MAX)
}

/// `duration` in whole microseconds, rounded down; a duration past `u64::MAX` µs saturates.
fn micros_down(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// Whether the lease ending at `deadline` has lapsed under `witnessed_lo`, the greatest true-time-safe keeper-witnessed
/// lower bound on now (`earliest_end_us <= t_end`) the caller holds (`logkeeper_law::irreversible_expiry_reached`).
pub fn lapsed(deadline: Timestamp, witnessed_lo: Option<Timestamp>) -> bool {
    logkeeper_law::irreversible_expiry_reached(deadline.0, witnessed_lo.map(|lo| lo.0))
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

/// The true-time wait covering a local monotonic/boot clock duration `duration` (rounded up to whole microseconds):
/// inflated by `max_rate_ppm` plus [`LEASE_PRECISION_US`] (`logkeeper_law::key_lease_wait_us`), saturating at
/// `u64::MAX` µs. Invalid `max_rate_ppm >= 1_000_000` fails closed to `Duration::from_micros(u64::MAX)`.
pub fn rate_inflated(duration: Duration, max_rate_ppm: u32) -> Duration {
    Duration::from_micros(logkeeper_law::key_lease_wait_us(micros_up(duration), max_rate_ppm))
}

/// Overflow-checked expiry deadline for a local-clock lease of `duration` started at or before true-time upper bound
/// `start_upper` (`t_begin <= start_upper`): `start_upper` plus [`rate_inflated`]
/// (`logkeeper_law::safe_expiry_deadline`).
pub fn deadline_with_rate_margin(start_upper: Timestamp, duration: Duration, max_rate_ppm: u32) -> Option<Timestamp> {
    logkeeper_law::safe_expiry_deadline(start_upper.0, micros_up(duration), max_rate_ppm).map(Timestamp)
}

/// Whether a lease holder whose confirmed lease runs for `lease` still safely excludes any successor `elapsed`
/// monotonic/boot time after the local send of its last confirmed claim or renewal, reserving two-sided rate drift
/// (`2 * max_rate_ppm`), [`LEASE_PRECISION_US`], and `skew_budget` (`logkeeper_law::holder_lease_holds_us`). Immune to
/// host wall-clock backwards jumps. `elapsed` and `skew_budget` round up, `lease` rounds down.
pub fn holder_lease_holds(elapsed: Duration, lease: Duration, skew_budget: Duration, max_rate_ppm: u32) -> bool {
    logkeeper_law::holder_lease_holds_us(micros_up(elapsed), micros_down(lease), micros_up(skew_budget), max_rate_ppm)
}

/// Progress-side check (strictly separated from safety): whether a pre-expiry renewal warning window `notice` (rounded
/// down) strictly exceeds the X-7 uncertainty band (`max_behind_us + max_ahead_us`) plus `min_renewal_budget` (rounded
/// up) (`logkeeper_law::renewal_notice_sufficient`).
pub fn renewal_notice_sufficient(
    notice: Duration,
    max_behind_us: u64,
    max_ahead_us: u64,
    min_renewal_budget: Duration,
) -> bool {
    logkeeper_law::renewal_notice_sufficient(
        micros_down(notice),
        max_behind_us,
        max_ahead_us,
        micros_up(min_renewal_budget),
    )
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
