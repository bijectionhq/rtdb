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
//! A leased claim is an instance of Logkeeper's lease composition (`logkeeper_law::Lease`, Lean `Logkeeper.Lease`): its
//! deadline is the first arming ([`arm`], `Lease::grant`), a holder uses it only while the holder's half holds
//! ([`before`], `Lease::usable`), and its lapse is the end's half on a witnessed floor ([`lapsed`], `Lease::expire`).
//! [`arm`] is RTDB's one arming rule: every deadline (a lease, an erase's legal and in-flight bounds, a receipt's
//! retention, a review) arms through it and is refused, never saturated, past the timestamp range; each caller states
//! what a refusal means for it (Phase 20 G3, owner decision 3 of Phase 21).
//!
//! Every scalar rule here is Logkeeper's (`logkeeper_law::lease`, `logkeeper_law::clock`), the one copy of each X-7
//! lease and clock judgment (Kernel8 lane 01, C15-02). This module only converts RTDB's [`Timestamp`] and
//! [`Duration`] to microseconds and delegates: `Timestamp(t)` is `t` µs, elapsed times and budgets round up to whole
//! microseconds, and a lease length or notice window rounds down, so no conversion lengthens a lease.

use std::time::Duration;

mod deadline;
pub use deadline::{Answering, arm_less, before, before_reserve, lapsed};

/// The lease composition and its settlement line, for every RTDB lease whose fence is not a timestamp (a read witness's
/// cut: `rtdb_reclaim_ledger::held_answers`).
pub use logkeeper_law::{Lease, Verdict, WitnessedTime};

use crate::timestamp::Timestamp;

pub use logkeeper_law::{
    BoundedInterval, ClockBounds, DEFAULT_MAX_AHEAD_US, DEFAULT_MAX_BEHIND_US, DEFAULT_MAX_RATE_PPM,
    DeadlineVerdict, DurableTimeFact, EvidenceOrigin, IrreversibleDeadline, LEASE_PRECISION_US,
    OfflineBounds, OnlineBounds, SafeLowerBound, SignedReading,
};

/// `duration` in whole microseconds, rounded up; a duration past `u64::MAX` µs saturates.
pub(crate) fn micros_up(duration: Duration) -> u64 {
    deadline::checked_micros_up(parts(duration)).unwrap_or(u64::MAX)
}

fn parts(duration: Duration) -> (u64, u32) {
    (duration.as_secs(), duration.subsec_nanos())
}

/// `duration` in whole microseconds, rounded down; a duration past `u64::MAX` µs saturates.
fn micros_down(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// Tier 1 (RTDB adapter): a raw, unmargined keeper lower-bound timestamp.
///
/// Cannot be passed to [`lapsed_deadline`] without widening ONCE via
/// [`Self::widen_once`] into a [`WitnessedLower`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RawSignedLower(Timestamp);

impl RawSignedLower {
    pub const fn from_raw(raw: Timestamp) -> Self {
        Self(raw)
    }

    pub const fn as_raw_timestamp(self) -> Timestamp {
        self.0
    }

    /// Single one-way widening under validated X-7 [`ClockBounds`]: subtracts
    /// `bounds.max_ahead_us` once via [`SignedReading::lower_bound`].
    pub const fn widen_once(self, bounds: ClockBounds) -> Option<WitnessedLower> {
        let Some(reading) = SignedReading::new(self.0.0, bounds) else {
            return None;
        };
        match reading.lower_bound() {
            Ok(safe) => Some(WitnessedLower::from_safe_lower(safe)),
            Err(_) => None,
        }
    }
}

/// Tier 2/3 (RTDB adapter): a true-time-safe keeper-witnessed lower bound
/// (`earliest_end_us <= t_end`) that has ALREADY been widened ONCE.
///
/// No method exists to subtract `max_ahead_us` a second time, making double
/// error margins unrepresentable by construction (Phase 8 Lane 05, C15-07).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WitnessedLower(Timestamp);

impl WitnessedLower {
    pub const fn from_safe_lower(bound: SafeLowerBound) -> Self {
        Self(Timestamp(bound.as_micros()))
    }

    pub const fn from_durable_fact(fact: DurableTimeFact) -> Self {
        Self(Timestamp(fact.safe_lower_us()))
    }

    /// Restores a lower bound that was ALREADY widened once before persistence
    /// (for example `HeadWitness` or an `RTE\x04` or `RTZ\x04` folded witness).
    pub const fn from_persisted_widened(widened: Timestamp) -> Self {
        Self(widened)
    }

    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }

    pub const fn as_micros(self) -> i64 {
        self.0.0
    }

    pub const fn max_floor(self, other: Self) -> Self {
        if self.0.0 >= other.0.0 { self } else { other }
    }
}

/// Typed one lapse law: true iff a widened-once [`WitnessedLower`] is present
/// and at or past `deadline`. Silence (`None`) never lapses.
///
/// Passing a raw [`RawSignedLower`] or bare [`Timestamp`] fails to compile:
///
/// ```compile_fail
/// use rtdb_value::lapse::{IrreversibleDeadline, RawSignedLower, lapsed_deadline};
/// use rtdb_value::timestamp::Timestamp;
/// let raw = RawSignedLower::from_raw(Timestamp(100));
/// let _ = lapsed_deadline(IrreversibleDeadline::at(100), Some(raw));
/// ```
///
/// The judgement is Logkeeper's "past" at the floor (`logkeeper_law::witness_passed`, Lean
/// `Logkeeper.WitnessedTime.Witness.passed`, laws `PassedSound` and `PassedComplete`).
pub fn lapsed_deadline(deadline: IrreversibleDeadline, witnessed_lo: Option<WitnessedLower>) -> bool {
    lapsed(Timestamp(deadline.as_micros()), witnessed_lo.map(WitnessedLower::as_timestamp))
}

/// The deadline `duration` after `ceiling`, a keeper-witnessed upper bound on the start of the span it arms from:
/// `logkeeper_law::arm_deadline` (Lean `Logkeeper.WitnessedTime.Witness.arm`, law `ArmSound`), so it lies at least
/// `duration` after every start the witness admits and cannot expire early. `duration` rounds up to whole microseconds.
/// `None` past the timestamp range: refused, never wrapped or clamped.
///
/// It is the lease's first arming (`logkeeper_law::Lease::grant`, law `grant_fence_sound`); `None` is a lease never granted.
pub fn arm(ceiling: Timestamp, duration: Duration) -> Option<Timestamp> {
    deadline::arm(ceiling, parts(duration))
}

/// Whether evidence whose last claim starts at `last` can still be asked for, when every claim on it lasts at most
/// `retention`. It ends only once each of them has lapsed at `witnessed`.
pub fn answering(last: Timestamp, retention: Duration, witnessed: Option<Timestamp>) -> Answering {
    deadline::answering(last, parts(retention), witnessed)
}

pub use logkeeper_law::Stamp;

/// Logkeeper's witnessed origin (`logkeeper_law::stamp`, Lean `Logkeeper.WitnessedTime.Stamp.assign`): the instant a
/// stamp takes under a keeper witness whose upper bound is `ceiling`, above `floor`. It is `ceiling` itself, carrying it
/// (`stamp_le_ceiling`), or `None` when `floor` passes the ceiling or there is none. `floor` (a predecessor, a census
/// moment, an ordering sample, a hint) decides only whether a stamp is given, never which (`Stamp.assign_host_inert`).
pub fn stamp(ceiling: Option<Timestamp>, floor: Timestamp) -> Option<Stamp> {
    logkeeper_law::stamp(ceiling.map(|ceiling| ceiling.0), floor.0)
}

/// Return the exact armed deadline only when the folded witness reaches
/// it. Neither an unrepresentable deadline nor silence can expire a claim.
pub fn expired_deadline(time: Timestamp, retention: Duration, witnessed: Option<Timestamp>) -> Option<Timestamp> {
    deadline::expired_deadline(time, parts(retention), witnessed)
}

/// The true-time wait covering a local monotonic/boot clock duration `duration` (rounded up to whole microseconds):
/// inflated by `max_rate_ppm` plus [`LEASE_PRECISION_US`] (`logkeeper_law::key_lease_wait_us`), saturating at
/// `u64::MAX` µs. Invalid `max_rate_ppm >= 1_000_000` fails closed to `Duration::from_micros(u64::MAX)`.
pub fn rate_inflated(duration: Duration, max_rate_ppm: u32) -> Duration {
    Duration::from_micros(logkeeper_law::key_lease_wait_us(micros_up(duration), max_rate_ppm))
}

/// Expiry deadline for a local-clock lease of `duration` started at or before true-time upper bound `start_upper`
/// (`t_begin <= start_upper`): the X-7 rate wait ([`rate_inflated`], `logkeeper_law::key_lease_wait_us`) armed on
/// `start_upper` (`logkeeper_law::arm_deadline`, Lean `Logkeeper.WitnessedTime.Witness.arm`). `None` past the
/// timestamp range.
pub fn deadline_with_rate_margin(start_upper: Timestamp, duration: Duration, max_rate_ppm: u32) -> Option<Timestamp> {
    deadline::with_rate_margin(start_upper, parts(duration), max_rate_ppm)
}

/// Whether a lease holder whose confirmed lease runs for `lease` still safely excludes any successor `elapsed`
/// monotonic/boot time after the local send of its last confirmed claim or renewal, reserving two-sided rate drift
/// (`2 * max_rate_ppm`), [`LEASE_PRECISION_US`], and `skew_budget` (`logkeeper_law::holder_lease_holds_us`). Immune to
/// host wall-clock backwards jumps. `elapsed` and `skew_budget` round up, `lease` rounds down.
pub fn holder_lease_holds(elapsed: Duration, lease: Duration, skew_budget: Duration, max_rate_ppm: u32) -> bool {
    logkeeper_law::holder_lease_holds_us(micros_up(elapsed), micros_down(lease), micros_up(skew_budget), max_rate_ppm)
}

/// How long a holder has held something since it read its two clocks: the larger of the scheduling `ticks` since then,
/// which stop during a host suspend, and the time between the suspend counts `counted_from` and `counted`
/// (`logkeeper_law::held_ns`). A count that was there at the start and is missing or reversed now bounds nothing, so
/// the holder has held it for the longest time there is.
pub fn held_for(ticks: Duration, counted_from: Option<Duration>, counted: Option<Duration>) -> Duration {
    let held = logkeeper_law::held_ns(ticks.as_nanos(), counted_from.map(|at| at.as_nanos()), counted.map(|at| at.as_nanos()));
    u64::try_from(held).map_or(Duration::MAX, Duration::from_nanos)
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
    fn an_armed_deadline_rounds_its_duration_up_and_refuses_past_the_range() {
        assert_eq!(arm(Timestamp(5), Duration::from_micros(3)), Some(Timestamp(8)));
        assert_eq!(arm(Timestamp(5), Duration::from_nanos(3_001)), Some(Timestamp(9)));
        assert_eq!(arm(Timestamp(i64::MAX - 1), Duration::from_micros(1)), Some(Timestamp(i64::MAX)));
        assert_eq!(arm(Timestamp(i64::MAX - 1), Duration::from_micros(2)), None);
    }

    #[test]
    fn answer_expiry_reports_the_original_armed_time() {
        let retention = Duration::new(1, 1);
        let start = Timestamp(-1_000_000);
        assert_eq!(expired_deadline(start, retention, None), None);
        assert_eq!(expired_deadline(start, retention, Some(Timestamp(0))), None);
        assert_eq!(expired_deadline(start, retention, Some(Timestamp(1))), Some(Timestamp(1)));
        assert_eq!(expired_deadline(start, retention, Some(Timestamp(9))), Some(Timestamp(1)));
        let last = Timestamp(i64::MAX);
        assert_eq!(expired_deadline(last, retention, Some(last)), None);
    }

    #[test]
    fn saturation_cannot_manufacture_a_deadline_from_the_minimum_timestamp() {
        let start = Timestamp(i64::MIN);
        let full = Duration::from_micros(u64::MAX);
        assert_eq!(arm(start, full), Some(Timestamp(i64::MAX)));
        assert_eq!(arm(start, full + Duration::from_nanos(1)), None);
        assert_eq!(deadline_with_rate_margin(start, Duration::ZERO, 1_000_000), None);
        assert_eq!(deadline_with_rate_margin(start, full, 0), None);
        let exact = full - Duration::from_micros(LEASE_PRECISION_US);
        assert_eq!(deadline_with_rate_margin(start, exact, 0), Some(Timestamp(i64::MAX)));
    }

    #[test]
    fn before_is_judged_strictly_at_the_witnessed_upper_bound() {
        assert!(before(Timestamp(10), Timestamp(9)));
        assert!(!before(Timestamp(10), Timestamp(10)));
        assert!(!before(Timestamp(10), Timestamp(11)));
    }

    #[test]
    fn an_unrepresentable_clock_margin_supplies_no_expiry_evidence() {
        let wide = ClockBounds { max_ahead_us: u64::MAX, ..ClockBounds::DEFAULT };
        let raw = RawSignedLower::from_raw(Timestamp(i64::MAX));
        // The mathematical floor is i64::MIN. Clamping the margin
        // to i64::MAX would manufacture evidence for deadline zero.
        assert_eq!(raw.widen_once(wide), None);
        assert!(!lapsed_deadline(IrreversibleDeadline::at(0), raw.widen_once(wide)));
        let earliest = RawSignedLower::from_raw(Timestamp(i64::MIN));
        assert_eq!(earliest.widen_once(ClockBounds::DEFAULT), None);
    }

    #[test]
    fn raw_signed_lower_widens_once_before_lapsing_an_irreversible_deadline() {
        let bounds = ClockBounds::DEFAULT;
        let deadline = IrreversibleDeadline::at(10_000_000);
        assert!(!lapsed_deadline(deadline, None));

        // Raw keeper lower bound at deadline is still within the 1.5s ahead margin: does not lapse once widened.
        let at_deadline = RawSignedLower::from_raw(Timestamp(10_000_000)).widen_once(bounds).unwrap();
        assert_eq!(at_deadline.as_micros(), 8_500_000);
        assert!(!lapsed_deadline(deadline, Some(at_deadline)));

        let one_before = RawSignedLower::from_raw(Timestamp(10_000_000 + DEFAULT_MAX_AHEAD_US as i64 - 1))
            .widen_once(bounds)
            .unwrap();
        assert!(!lapsed_deadline(deadline, Some(one_before)));

        let at_margin = RawSignedLower::from_raw(Timestamp(10_000_000 + DEFAULT_MAX_AHEAD_US as i64))
            .widen_once(bounds)
            .unwrap();
        assert_eq!(at_margin.as_micros(), 10_000_000);
        assert!(lapsed_deadline(deadline, Some(at_margin)));

        // DurableTimeFact preserves widened_lo directly without double subtraction.
        let fact = DurableTimeFact::from_persisted(at_margin.as_micros(), None, bounds).unwrap();
        assert_eq!(WitnessedLower::from_durable_fact(fact), at_margin);
        assert!(lapsed_deadline(deadline, Some(WitnessedLower::from_durable_fact(fact))));
    }

    #[test]
    fn rate_inflated_covers_slow_boot_clock_and_timer_precision() {
        // 600s at 500 ppm slow => ceil(600_000_000 * 1_000_000 / 999_500) = 600_300_151 µs, plus the precision
        let wait = 600_300_151 + LEASE_PRECISION_US;
        assert_eq!(rate_inflated(Duration::from_secs(600), DEFAULT_MAX_RATE_PPM), Duration::from_micros(wait));
        assert_eq!(
            deadline_with_rate_margin(Timestamp(1_000_000), Duration::from_secs(600), DEFAULT_MAX_RATE_PPM),
            Some(Timestamp(1_000_000 + i64::try_from(wait).unwrap())),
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
    fn a_suspend_counts_against_a_holder_whose_ticks_stopped() {
        let second = Duration::from_secs(1);
        assert_eq!(held_for(second, Some(second), Some(60 * second)), 59 * second);
        assert_eq!(held_for(3 * second, Some(second), Some(2 * second)), 3 * second);
        assert_eq!(held_for(second, None, Some(60 * second)), second, "a host without the count has only ticks");
        assert_eq!(held_for(second, Some(2 * second), Some(second)), Duration::MAX, "a reversed count bounds nothing");
        assert_eq!(held_for(second, Some(second), None), Duration::MAX, "a lost count bounds nothing");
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
