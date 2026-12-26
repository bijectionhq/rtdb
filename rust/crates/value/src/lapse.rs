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

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline;
pub use deadline::{Answering, arm_less};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock_step;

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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WitnessedLower(Timestamp);

#[cfg(verus_keep_ghost)]
verus! {

impl WitnessedLower {
    pub closed spec fn at(self) -> Timestamp { self.0 }
}

impl Timestamp {
    /// The witness has reached this instant. Silence has reached none.
    pub open spec fn passed(self, witnessed: Option<WitnessedLower>) -> bool {
        witnessed matches Some(lo) && self.0 <= lo.at().0
    }
}

}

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

    pub const fn as_micros(self) -> i64 {
        self.0.0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WitnessedLower {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }
}

/// A keeper-witnessed upper bound on the start of the round that gave it, already widened once: what is judged at it
/// began no later. Only a fresh one lets a holder act, because the bound says nothing about a later instant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WitnessedUpper(Timestamp);

impl WitnessedUpper {
    /// The upper end of a round whose clock margin is already added.
    pub const fn from_widened(widened: Timestamp) -> Self {
        Self(widened)
    }

    /// A decision time that its writer assigned at or after the upper bound of its round (`rtdb_writer`
    /// `grant_witnessed`), so it bounds the start of that round as well.
    pub const fn from_decided(decided: Timestamp) -> Self {
        Self(decided)
    }

    pub const fn as_timestamp(self) -> Timestamp {
        self.0
    }
}

/// The one lapse law: true iff a [`WitnessedLower`] is present and at or past `deadline`. Silence (`None`) never lapses.
///
/// ```
/// use rtdb_value::{lapse::{WitnessedLower, lapsed}, timestamp::Timestamp};
/// assert!(lapsed(Timestamp(100), Some(WitnessedLower::from_persisted_widened(Timestamp(100)))));
/// ```
///
/// An upper bound can be past a deadline that true time has not reached, so it ends nothing:
///
/// ```compile_fail,E0308
/// use rtdb_value::{lapse::{WitnessedUpper, lapsed}, timestamp::Timestamp};
/// lapsed(Timestamp(100), Some(WitnessedUpper::from_widened(Timestamp(100))));
/// ```
///
/// Neither does a bound without its clock margin, nor a time that says no side:
///
/// ```compile_fail,E0308
/// use rtdb_value::{lapse::{RawSignedLower, lapsed}, timestamp::Timestamp};
/// lapsed(Timestamp(100), Some(RawSignedLower::from_raw(Timestamp(100))));
/// ```
///
/// ```compile_fail,E0308
/// use rtdb_value::{lapse::lapsed, timestamp::Timestamp};
/// lapsed(Timestamp(100), Some(Timestamp(100)));
/// ```
///
/// The judgement is Logkeeper's "past" at the floor (`logkeeper_law::witness_passed`, Lean
/// `Logkeeper.WitnessedTime.Witness.passed`, laws `PassedSound` and `PassedComplete`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == deadline.passed(witnessed_lo)))]
pub fn lapsed(deadline: Timestamp, witnessed_lo: Option<WitnessedLower>) -> bool {
    let floor = match witnessed_lo {
        Some(witnessed) => Some(witnessed.as_timestamp()),
        None => None,
    };
    deadline::lapsed(deadline, floor)
}

/// Which clock can close a fork while the database holds its disposition.
/// A single-writer database can use its exact lower bound as a zero-skew
/// receipt clock. A hosted pool must use its durable receipt watermark for
/// unseen orders, which accounts for clock uncertainty and unfinished acts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkWindow {
    Unseen { issued_millis: u64 },
    Prepared { began_millis: i64 },
    Attached,
}

/// Only for a fresh attachment of a known hidden birth. A prior
/// attachment answers its own replay independently of both clocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachWindow {
    Open,
    BeforePreparation,
    KeyExpired,
    ReservationExpired,
}

impl ForkWindow {
    pub fn pending(issued_millis: u64, began: Option<i64>) -> Self {
        match began {
            None => Self::Unseen { issued_millis },
            Some(began_millis) => Self::Prepared { began_millis },
        }
    }

    /// The hosted Attach receipt takes the issuance of the original fork.
    /// A late preparation can still be present after that receipt horizon.
    /// It cannot begin a fresh Attach and is not yet a discarded reservation.
    pub fn attachment(issued_millis: u64, began_millis: i64, lower: WitnessedLower) -> AttachWindow {
        if lower.as_micros().div_euclid(1_000) < began_millis {
            AttachWindow::BeforePreparation
        } else if Self::pending(issued_millis, Some(began_millis)).expired(Some(lower)) {
            AttachWindow::ReservationExpired
        } else if Self::pending(issued_millis, None).expired(Some(lower)) {
            AttachWindow::KeyExpired
        } else {
            AttachWindow::Open
        }
    }

    /// An embedded expiry takes the same lower witness as the hosted fork
    /// timer. The timer may win at equality. Silence cannot take either end.
    pub fn expired(self, lower: Option<WitnessedLower>) -> bool {
        use crate::birth::{LIFECYCLE_RETRY_MILLIS, reservation_end};
        let deadline = match self {
            Self::Unseen { issued_millis } => {
                let Some(at) = issued_millis.checked_mul(1_000).and_then(|us| i64::try_from(us).ok())
                    .and_then(|issued| arm(Timestamp(issued), Duration::from_millis(LIFECYCLE_RETRY_MILLIS)))
                    else { return false };
                at
            }
            // Same conversion as DuePurpose::Fork. A finished hidden
            // preparation has no unsettled act racing its publication.
            Self::Prepared { began_millis } => Timestamp(reservation_end(began_millis).saturating_mul(1_000)),
            Self::Attached => return false,
        };
        lapsed(deadline, lower)
    }
}

/// Whether a holder may still act under `deadline`: the [`WitnessedUpper`] of a fresh round lies strictly before it.
///
/// ```
/// use rtdb_value::{lapse::{WitnessedUpper, before}, timestamp::Timestamp};
/// assert!(before(Timestamp(100), WitnessedUpper::from_widened(Timestamp(99))));
/// ```
///
/// A lower bound can lie far behind true time, so it lets nobody act:
///
/// ```compile_fail,E0308
/// use rtdb_value::{lapse::{WitnessedLower, before}, timestamp::Timestamp};
/// before(Timestamp(100), WitnessedLower::from_persisted_widened(Timestamp(99)));
/// ```
///
/// The judgement is Logkeeper's "not yet" at the ceiling (`logkeeper_law::witness_before`).
pub fn before(deadline: Timestamp, witnessed_upper: WitnessedUpper) -> bool {
    deadline::before(deadline, witnessed_upper.0)
}

/// Whether a witnessed upper bound leaves more than `reserve` before the deadline that is `recorded` after `ceiling`, in
/// whole microseconds. A deadline that the range does not hold leaves nothing.
///
/// ```compile_fail,E0308
/// use rtdb_value::{lapse::{WitnessedLower, before_reserve}, timestamp::Timestamp};
/// before_reserve(Timestamp(0), 100, 10, WitnessedLower::from_persisted_widened(Timestamp(50)));
/// ```
pub fn before_reserve(ceiling: Timestamp, recorded: u64, reserve: u64, witnessed_upper: WitnessedUpper) -> bool {
    deadline::before_reserve(ceiling, recorded, reserve, witnessed_upper.0)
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
pub fn answering(last: Timestamp, retention: Duration, witnessed: Option<WitnessedLower>) -> Answering {
    deadline::answering(last, parts(retention), witnessed.map(WitnessedLower::as_timestamp))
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
pub fn expired_deadline(time: Timestamp, retention: Duration, witnessed: Option<WitnessedLower>) -> Option<Timestamp> {
    deadline::expired_deadline(time, parts(retention), witnessed.map(WitnessedLower::as_timestamp))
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
    let (elapsed, lease, skew_budget) = clock_step::holder_terms(
        deadline::checked_micros_up(parts(elapsed)), parts(lease), deadline::checked_micros_up(parts(skew_budget)),
    );
    logkeeper_law::holder_lease_holds_us(elapsed, lease, skew_budget, max_rate_ppm)
}

/// How long a holder has held something since it read its two clocks: the larger of the scheduling `ticks` since then,
/// which stop during a host suspend, and the time between the suspend counts `counted_from` and `counted`
/// (`logkeeper_law::held_ns`). A count that was there at the start and is missing or reversed now bounds nothing, so
/// the holder has held it for the longest time there is.
pub fn held_for(ticks: Duration, counted_from: Option<Duration>, counted: Option<Duration>) -> Duration {
    let count = |counted: Option<Duration>| clock_step::count_nanoseconds(counted.map(parts));
    let held = logkeeper_law::held_ns(clock_step::nanoseconds(parts(ticks)), count(counted_from), count(counted));
    clock_step::held_nanoseconds(held.as_ns()).map_or(Duration::MAX, Duration::from_nanos)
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
    let (notice, budget) = clock_step::notice_terms(parts(notice), deadline::checked_micros_up(parts(min_renewal_budget)));
    logkeeper_law::renewal_notice_sufficient(notice, max_behind_us, max_ahead_us, budget)
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn lower(micros: i64) -> Option<WitnessedLower> {
        Some(WitnessedLower::from_persisted_widened(Timestamp(micros)))
    }

    const fn upper(micros: i64) -> WitnessedUpper {
        WitnessedUpper::from_widened(Timestamp(micros))
    }

    #[test]
    fn late_fork_preparation_owns_its_whole_timer_and_attachment_wins_forever() {
        use crate::birth::{LIFECYCLE_RETRY_MILLIS, reservation_end};
        let issued_millis = 7;
        let retry = ForkWindow::Unseen { issued_millis };
        let horizon = (issued_millis + LIFECYCLE_RETRY_MILLIS) as i64;
        assert!(!retry.expired(None));
        assert!(!retry.expired(lower(horizon * 1_000 - 1)));
        assert!(retry.expired(lower(horizon * 1_000)));
        let began_millis = horizon - 1;
        let prepared = ForkWindow::Prepared { began_millis };
        assert!(!prepared.expired(None));
        assert!(!prepared.expired(lower(horizon * 1_000)));
        let attach = |at| ForkWindow::attachment(issued_millis, began_millis, lower(at).unwrap());
        assert_eq!(attach(began_millis * 1_000 - 1), AttachWindow::BeforePreparation);
        assert_eq!(attach(horizon * 1_000 - 1), AttachWindow::Open);
        assert_eq!(attach(horizon * 1_000), AttachWindow::KeyExpired);
        assert_eq!(attach(reservation_end(began_millis) * 1_000), AttachWindow::ReservationExpired);
        assert!(!prepared.expired(lower(reservation_end(began_millis) * 1_000 - 1)));
        assert!(prepared.expired(lower(reservation_end(began_millis) * 1_000)));
        assert!(!ForkWindow::Attached.expired(lower(i64::MAX)));
        assert!(!(ForkWindow::Unseen { issued_millis: u64::MAX }).expired(lower(i64::MAX)));
        assert_eq!(reservation_end(i64::MAX - 1), i64::MAX);
        let last = ForkWindow::Prepared { began_millis: i64::MAX - 1 };
        assert!(!last.expired(lower(i64::MAX - 1)));
        assert!(last.expired(lower(i64::MAX)));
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
