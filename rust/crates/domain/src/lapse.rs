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
//! RTDB applies Logkeeper.Lease and Logkeeper.WitnessedTime to local claims.
//! Elapsed times and budgets round up to whole microseconds.
//! Lease lengths and notice windows round down so conversion cannot lengthen a lease.
//!
//! A reading of keeper time has a side, and each judgement takes one side only:
//! - [`WitnessedLower`], "it is certainly later than this", ends a claim ([`lapsed`], [`answering`], [`expired_deadline`]).
//! - [`WitnessedUpper`], "it is certainly not yet later than this", lets its holder still act ([`before`],
//!   [`before_reserve`]).
//!
//! The two do not convert into each other and have no order between them, and a bare [`Timestamp`] is neither. A
//! [`Duration`] is a span of one host's own clock ([`held_for`]) and is judged against no deadline here.

#![allow(unexpected_cfgs)]

use std::time::Duration;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witnessed;
pub use witnessed::{WitnessedLower, WitnessedUpper, before, before_reserve, lapsed};
pub use deadline::{Answering, arm_less};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock_step;

use rtdb_value::timestamp::Timestamp;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

pub const DEFAULT_MAX_AHEAD_US: u64 = 1_500_000;
pub const DEFAULT_MAX_BEHIND_US: u64 = 500_000;
pub const DEFAULT_MAX_RATE_PPM: u32 = 500;
pub const MAX_CLOCK_RATE_PPM: u32 = 5_000;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub const LEASE_PRECISION_US: u64 = 1_002;

/// RTDB policy on raw signed readings. A public trusted-time observation is already widened.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ClockBounds {
    pub max_behind_us: u64,
    pub max_ahead_us: u64,
    pub max_rate_ppm: u32,
}

impl ClockBounds {
    pub const DEFAULT: Self = Self {
        max_behind_us: DEFAULT_MAX_BEHIND_US, max_ahead_us: DEFAULT_MAX_AHEAD_US, max_rate_ppm: DEFAULT_MAX_RATE_PPM,
    };
    pub const EXACT: Self = Self { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 0 };

    pub const fn new(max_behind_us: u64, max_ahead_us: u64, max_rate_ppm: u32) -> Option<Self> {
        let bounds = Self { max_behind_us, max_ahead_us, max_rate_ppm };
        if bounds.is_valid() { Some(bounds) } else { None }
    }

    pub const fn is_valid(self) -> bool {
        self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= 600_000_000 && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
    }

    pub const fn covers(self, other: Self) -> bool {
        self.max_ahead_us >= other.max_ahead_us && self.max_behind_us >= other.max_behind_us && self.max_rate_ppm >= other.max_rate_ppm
    }

    pub const fn join(self, other: Self) -> Self {
        Self {
            max_behind_us: if self.max_behind_us > other.max_behind_us { self.max_behind_us } else { other.max_behind_us },
            max_ahead_us: if self.max_ahead_us > other.max_ahead_us { self.max_ahead_us } else { other.max_ahead_us },
            max_rate_ppm: if self.max_rate_ppm > other.max_rate_ppm { self.max_rate_ppm } else { other.max_rate_ppm },
        }
    }

    pub const fn union(self, other: Self) -> Option<Self> {
        if self.is_valid() && other.is_valid() { Some(self.join(other)) } else { None }
    }

    pub fn to_be_bytes(self) -> [u8; 20] {
        let mut bytes = [0; 20];
        bytes[..8].copy_from_slice(&self.max_behind_us.to_be_bytes());
        bytes[8..16].copy_from_slice(&self.max_ahead_us.to_be_bytes());
        bytes[16..].copy_from_slice(&self.max_rate_ppm.to_be_bytes());
        bytes
    }

    pub fn from_be_bytes(bytes: [u8; 20]) -> Option<Self> {
        Self::new(
            u64::from_be_bytes(bytes[..8].try_into().ok()?),
            u64::from_be_bytes(bytes[8..16].try_into().ok()?),
            u32::from_be_bytes(bytes[16..].try_into().ok()?),
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SafeLowerBound {
    at_us: i64,
    bounds: ClockBounds,
}

impl SafeLowerBound {
    pub const fn from_widened(at_us: i64, bounds: ClockBounds) -> Option<Self> {
        if bounds.is_valid() { Some(Self { at_us, bounds }) } else { None }
    }

    pub const fn as_micros(self) -> i64 { self.at_us }
    pub const fn clock_bounds(self) -> ClockBounds { self.bounds }

    pub fn max_floor(self, other: Self) -> Self {
        Self { at_us: self.at_us.max(other.at_us), bounds: self.bounds.join(other.bounds) }
    }
}

/// A persisted observation cannot acquire a later floor through a policy change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableTimeFact {
    lower: SafeLowerBound,
    upper: Option<i64>,
}

impl DurableTimeFact {
    pub fn from_persisted(lo: i64, upper: Option<i64>, bounds: ClockBounds) -> Option<Self> {
        if upper.is_some_and(|hi| hi < lo) { return None; }
        Some(Self { lower: SafeLowerBound::from_widened(lo, bounds)?, upper })
    }

    pub const fn safe_lower_us(self) -> i64 { self.lower.as_micros() }
    pub const fn safe_upper_us(self) -> Option<i64> { self.upper }
    pub const fn widened_under(self) -> ClockBounds { self.lower.clock_bounds() }

    pub fn max_floor(self, next: Self) -> Self {
        let lower = self.lower.max_floor(next.lower);
        let upper = next.upper.or(self.upper).map(|hi| hi.max(lower.as_micros()));
        Self { lower, upper }
    }
}

/// `duration` in whole microseconds, rounded up; a duration past `u64::MAX` µs saturates.
pub(crate) fn micros_up(duration: Duration) -> u64 {
    clock_step::or_most(deadline::checked_micros_up(parts(duration)))
}

fn parts(duration: Duration) -> (u64, u32) {
    (duration.as_secs(), duration.subsec_nanos())
}

/// Tier 1 (RTDB adapter): a raw, unmargined keeper lower-bound timestamp.
///
/// Cannot be passed to [`lapsed`] without widening ONCE via
/// [`Self::widen_once`] into a [`WitnessedLower`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RawSignedLower(Timestamp);

impl RawSignedLower {
    pub const fn from_raw(raw: Timestamp) -> Self {
        Self(raw)
    }

    /// Single one-way widening under validated X-7 [`ClockBounds`]: subtracts
    /// `bounds.max_ahead_us` once.
    pub const fn widen_once(self, bounds: ClockBounds) -> Option<WitnessedLower> {
        if !bounds.is_valid() { return None; }
        match self.0.0.checked_sub_unsigned(bounds.max_ahead_us) {
            Some(lo) => Some(WitnessedLower(Timestamp(lo))),
            None => None,
        }
    }
}

impl From<crate::time::TrustedTime> for WitnessedLower {
    fn from(sample: crate::time::TrustedTime) -> Self {
        Self(sample.timestamp())
    }
}

impl WitnessedLower {
    pub const fn from_safe_lower(bound: SafeLowerBound) -> Self {
        Self(Timestamp(bound.as_micros()))
    }

    pub const fn from_durable_fact(fact: DurableTimeFact) -> Self {
        Self(Timestamp(fact.safe_lower_us()))
    }
}

/// The deadline `duration` after `ceiling`, a keeper-witnessed upper bound on the start of the span it arms from:
/// (Lean `Logkeeper.WitnessedTime.Witness.arm`, law `ArmSound`), so it lies at least
/// `duration` after every start the witness admits and cannot expire early. `duration` rounds up to whole microseconds.
/// `None` past the timestamp range: refused, never wrapped or clamped.
///
pub fn arm(ceiling: Timestamp, duration: Duration) -> Option<Timestamp> {
    deadline::arm(ceiling, parts(duration))
}

/// Whether evidence whose last claim starts at `last` can still be asked for, when every claim on it lasts at most
/// `retention`. It ends only once each of them has lapsed at `witnessed`.
pub fn answering(last: Timestamp, retention: Duration, witnessed: Option<WitnessedLower>) -> Answering {
    deadline::answering(last, parts(retention), witnessed.map(WitnessedLower::as_timestamp))
}

/// An erase stamp is exactly the observed ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stamp(Timestamp);

impl Stamp {
    pub fn time(self) -> i64 { self.0.0 }
    pub fn ceiling(self) -> i64 { self.0.0 }
    pub fn arm(self, length_us: u64) -> Option<i64> { self.time().checked_add_unsigned(length_us) }
}

/// Logkeeper's witnessed origin (Lean `Logkeeper.WitnessedTime.Stamp.assign`): the instant a
/// stamp takes under a keeper witness whose upper bound is `ceiling`, above `floor`. It is `ceiling` itself, carrying it
/// (`stamp_le_ceiling`), or `None` when `floor` passes the ceiling or there is none. `floor` (a predecessor, a census
/// moment, an ordering sample, a hint) decides only whether a stamp is given, never which (`Stamp.assign_host_inert`).
pub fn stamp(ceiling: Option<Timestamp>, floor: Timestamp) -> Option<Stamp> {
    ceiling.filter(|at| *at >= floor).map(Stamp)
}

/// Return the exact armed deadline only when the folded witness reaches
/// it. Neither an unrepresentable deadline nor silence can expire a claim.
pub fn expired_deadline(time: Timestamp, retention: Duration, witnessed: Option<WitnessedLower>) -> Option<Timestamp> {
    deadline::expired_deadline(time, parts(retention), witnessed.map(WitnessedLower::as_timestamp))
}

/// The slowest rate Premise ledger X-5 admits a host's monotonic clock, two thirds of true time, as Logkeeper's rate
/// bound: `1_000_000 - 333_334 = 666_666` counted µs per true million, just under two thirds, so a count never stands
/// for less true time than it may have taken.
pub const HOST_SLOWEST_RATE_PPM: u32 = 333_334;

/// Maximum true time represented by a local count under a one-sided rate bound.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    (out is Some) == (rate_ppm < 1_000_000 && {
        let factor = 1_000_000 - rate_ppm as int;
        (counted_us as int * 1_000_000 + factor - 1) / factor <= u64::MAX
    }),
    out matches Some(us) ==> {
        let factor = 1_000_000 - rate_ppm as int;
        us as int == (counted_us as int * 1_000_000 + factor - 1) / factor
    },
))]
pub fn elapsed_ceiling_us(counted_us: u64, rate_ppm: u32) -> Option<u64> {
    if rate_ppm >= 1_000_000 { return None; }
    let rate = 1_000_000u128 - rate_ppm as u128;
    let ceil = (counted_us as u128 * 1_000_000 + rate - 1) / rate;
    if ceil > u64::MAX as u128 { None } else { Some(ceil as u64) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    (out is Some) == (rate < 1_000_000 && {
        let factor = 1_000_000 - rate as int;
        (length as int * 1_000_000 + factor - 1) / factor + 1_002 <= u64::MAX
    }),
    out matches Some(us) ==> {
        let factor = 1_000_000 - rate as int;
        us as int == (length as int * 1_000_000 + factor - 1) / factor + 1_002
    },
))]
fn wait_us(length: u64, rate: u32) -> Option<u64> {
    elapsed_ceiling_us(length, rate)?.checked_add(LEASE_PRECISION_US)
}

/// The true-time wait covering a local monotonic/boot clock duration `duration` (rounded up to whole microseconds):
/// inflated by `max_rate_ppm` plus [`LEASE_PRECISION_US`], saturating at
/// `u64::MAX` µs. Invalid `max_rate_ppm >= 1_000_000` fails closed to `Duration::from_micros(u64::MAX)`.
pub fn rate_inflated(duration: Duration, max_rate_ppm: u32) -> Duration {
    Duration::from_micros(wait_us(micros_up(duration), max_rate_ppm).unwrap_or(u64::MAX))
}

/// Expiry deadline for a local-clock lease of `duration` started at or before true-time upper bound `start_upper`
/// (`t_begin <= start_upper`): the X-7 rate wait ([`rate_inflated`]) armed on
/// `start_upper` (Lean `Logkeeper.WitnessedTime.Witness.arm`). `None` past the
/// timestamp range.
pub fn deadline_with_rate_margin(start_upper: Timestamp, duration: Duration, max_rate_ppm: u32) -> Option<Timestamp> {
    deadline::with_rate_margin(start_upper, parts(duration), max_rate_ppm)
}

/// Whether a lease holder whose confirmed lease runs for `lease` still safely excludes any successor `elapsed`
/// monotonic/boot time after the local send of its last confirmed claim or renewal, reserving two-sided rate drift
/// (`2 * max_rate_ppm`), [`LEASE_PRECISION_US`], and `skew_budget`. Immune to
/// host wall-clock backwards jumps. `elapsed` and `skew_budget` round up, `lease` rounds down.
pub fn holder_lease_holds(elapsed: Duration, lease: Duration, skew_budget: Duration, max_rate_ppm: u32) -> bool {
    let (elapsed, lease, skew_budget) = clock_step::holder_terms(
        deadline::checked_micros_up(parts(elapsed)), parts(lease), deadline::checked_micros_up(parts(skew_budget)),
    );
    let Some(rate) = max_rate_ppm.checked_mul(2) else { return false };
    let Some(available) = lease.checked_sub(skew_budget) else { return false };
    available <= i64::MAX as u64 && wait_us(elapsed, rate).is_some_and(|held| held < available)
}

/// How long a holder has held something since it read its two clocks: the larger of the scheduling `ticks` since then,
/// which stop during a host suspend, and the time between the suspend counts `counted_from` and `counted`.
/// A missing or reversed count bounds nothing, so
/// the holder has held it for the longest time there is.
pub fn held_for(ticks: Duration, counted_from: Option<Duration>, counted: Option<Duration>) -> Duration {
    let count = |counted: Option<Duration>| clock_step::count_nanoseconds(counted.map(parts));
    let (Some(from), Some(now)) = (count(counted_from), count(counted)) else { return Duration::MAX };
    let Some(span) = now.checked_sub(from) else { return Duration::MAX };
    clock_step::held_nanoseconds(span.max(clock_step::nanoseconds(parts(ticks)))).map_or(Duration::MAX, Duration::from_nanos)
}

/// Progress-side check (strictly separated from safety): whether a pre-expiry renewal warning window `notice` (rounded
/// down) strictly exceeds the X-7 uncertainty band (`max_behind_us + max_ahead_us`) plus `min_renewal_budget` (rounded
/// up).
pub fn renewal_notice_sufficient(
    notice: Duration,
    max_behind_us: u64,
    max_ahead_us: u64,
    min_renewal_budget: Duration,
) -> bool {
    let (notice, budget) = clock_step::notice_terms(parts(notice), deadline::checked_micros_up(parts(min_renewal_budget)));
    u128::from(notice) > u128::from(max_behind_us) + u128::from(max_ahead_us) + u128::from(budget)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_joins_policy_without_widening_a_floor_twice() {
        let wide = ClockBounds::new(1_000_000, 3_000_000, 100).unwrap();
        assert_eq!(ClockBounds::from_be_bytes(wide.to_be_bytes()), Some(wide));
        assert_eq!(ClockBounds::from_be_bytes([255; 20]), None);
        let earlier = DurableTimeFact::from_persisted(10, Some(11), wide).unwrap();
        let later = DurableTimeFact::from_persisted(20, None, ClockBounds::DEFAULT).unwrap();
        let folded = earlier.max_floor(later);
        assert_eq!(folded.safe_lower_us(), 20);
        assert_eq!(folded.widened_under(), ClockBounds::new(1_000_000, 3_000_000, 500).unwrap());
        assert!(DurableTimeFact::from_persisted(21, Some(20), wide).is_none());
    }

    const fn lower(micros: i64) -> Option<WitnessedLower> {
        Some(WitnessedLower::from_persisted_widened(Timestamp(micros)))
    }

    const fn upper(micros: i64) -> WitnessedUpper {
        WitnessedUpper::from_widened(Timestamp(micros))
    }

    #[test]
    fn only_a_witnessed_lower_bound_at_or_past_the_deadline_lapses_a_claim() {
        assert!(!lapsed(Timestamp(10), None), "silence never lapses a claim");
        assert!(!lapsed(Timestamp(10), lower(9)));
        assert!(lapsed(Timestamp(10), lower(10)));
        assert!(lapsed(Timestamp(10), lower(11)));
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
        assert_eq!(expired_deadline(start, retention, lower(0)), None);
        assert_eq!(expired_deadline(start, retention, lower(1)), Some(Timestamp(1)));
        assert_eq!(expired_deadline(start, retention, lower(9)), Some(Timestamp(1)));
        let last = Timestamp(i64::MAX);
        assert_eq!(expired_deadline(last, retention, lower(last.0)), None);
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
        assert!(before(Timestamp(10), upper(9)));
        assert!(!before(Timestamp(10), upper(10)));
        assert!(!before(Timestamp(10), upper(11)));
    }

    #[test]
    fn the_whole_interval_must_fit_before_the_reserve_is_deducted() {
        let start = Timestamp(i64::MAX - 10);
        assert!(before_reserve(start, 10, 3, upper(i64::MAX - 4)));
        assert!(!before_reserve(start, 10, 3, upper(i64::MAX - 3)));
        assert!(!before_reserve(start, 11, 3, upper(i64::MAX - 4)));
        assert!(before_reserve(start, 10, 10, upper(start.0 - 1)));
        assert!(!before_reserve(start, 10, 11, upper(start.0 - 2)));
    }

    #[test]
    fn an_unrepresentable_clock_margin_supplies_no_expiry_evidence() {
        let wide = ClockBounds { max_ahead_us: u64::MAX, ..ClockBounds::DEFAULT };
        let raw = RawSignedLower::from_raw(Timestamp(i64::MAX));
        // The mathematical floor is i64::MIN. Clamping the margin
        // to i64::MAX would manufacture evidence for deadline zero.
        assert_eq!(raw.widen_once(wide), None);
        assert!(!lapsed(Timestamp(0), raw.widen_once(wide)));
        let earliest = RawSignedLower::from_raw(Timestamp(i64::MIN));
        assert_eq!(earliest.widen_once(ClockBounds::DEFAULT), None);
    }

    #[test]
    fn raw_signed_lower_widens_once_before_lapsing_an_irreversible_deadline() {
        let bounds = ClockBounds::DEFAULT;
        let deadline = Timestamp(10_000_000);
        assert!(!lapsed(deadline, None));

        // Raw keeper lower bound at deadline is still within the 1.5s ahead margin: does not lapse once widened.
        let at_deadline = RawSignedLower::from_raw(Timestamp(10_000_000)).widen_once(bounds).unwrap();
        assert_eq!(at_deadline.as_micros(), 8_500_000);
        assert!(!lapsed(deadline, Some(at_deadline)));

        let one_before = RawSignedLower::from_raw(Timestamp(10_000_000 + DEFAULT_MAX_AHEAD_US as i64 - 1))
            .widen_once(bounds)
            .unwrap();
        assert!(!lapsed(deadline, Some(one_before)));

        let at_margin = RawSignedLower::from_raw(Timestamp(10_000_000 + DEFAULT_MAX_AHEAD_US as i64))
            .widen_once(bounds)
            .unwrap();
        assert_eq!(at_margin.as_micros(), 10_000_000);
        assert!(lapsed(deadline, Some(at_margin)));

        // DurableTimeFact preserves widened_lo directly without double subtraction.
        let fact = DurableTimeFact::from_persisted(at_margin.as_micros(), None, bounds).unwrap();
        assert_eq!(WitnessedLower::from_durable_fact(fact), at_margin);
        assert!(lapsed(deadline, Some(WitnessedLower::from_durable_fact(fact))));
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
        assert_eq!(held_for(second, None, Some(60 * second)), Duration::MAX);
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
