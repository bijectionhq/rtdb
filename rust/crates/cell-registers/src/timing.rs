//! Clock conversions, validated X-7 bounds/witness transport, and the single scope-aware receipt
//! watermark cutoff shared by cell records and Control.

use std::time::Duration;

use bijection_effects::{Monotonic, Tick};
use rtdb_domain::lapse::{ClockBounds, SafeLowerBound};
use rtdb_store::register::Millis;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::lapse::{WitnessedLower, WitnessedUpper}};
use serde::{Deserialize, Serialize};

#[path = "timing_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timing_step;
use timing_step::{Cutoff, Fault};

pub const RETRY_FOR: Duration = Duration::from_millis(rtdb_domain::birth::LIFECYCLE_RETRY_MILLIS);
pub const ACT_TIMEOUT: Duration = Duration::from_secs(120);

/// The tick that a register read has to have answered by, with the clock that it is on.
#[derive(Clone, Copy)]
pub struct ReadBefore<'a> {
    clock: &'a dyn Monotonic,
    deadline: Tick,
}

impl<'a> ReadBefore<'a> {
    pub fn new(clock: &'a dyn Monotonic, deadline: Tick) -> Self {
        Self { clock, deadline }
    }

    pub fn within(clock: &'a dyn Monotonic, duration: Duration) -> Self {
        Self::new(clock, clock.now().saturating_add(duration))
    }

    pub fn clock(&self) -> &'a dyn Monotonic {
        self.clock
    }

    pub fn is_over(&self) -> bool {
        self.clock.now() >= self.deadline
    }

    pub async fn elapsed(&self) {
        self.clock.sleep_until(self.deadline).await;
    }
}

pub fn wall_millis(wall: &dyn bijection_effects::WallClock) -> i64 {
    timing_step::since_epoch(wall.now().as_millis())
}

pub fn millis(duration: Duration) -> Millis {
    timing_step::held_millis(duration.as_millis())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireClockBounds {
    max_behind_us: u64,
    max_ahead_us: u64,
    max_rate_ppm: u32,
}

impl From<ValidatedClockBounds> for WireClockBounds {
    fn from(value: ValidatedClockBounds) -> Self {
        Self {
            max_behind_us: value.0.max_behind_us,
            max_ahead_us: value.0.max_ahead_us,
            max_rate_ppm: value.0.max_rate_ppm,
        }
    }
}

impl TryFrom<WireClockBounds> for ValidatedClockBounds {
    type Error = &'static str;

    fn try_from(wire: WireClockBounds) -> std::result::Result<Self, Self::Error> {
        ClockBounds::new(wire.max_behind_us, wire.max_ahead_us, wire.max_rate_ppm)
            .map(Self)
            .ok_or("invalid X-7 ClockBounds")
    }
}

/// Serde-validated X-7 [`ClockBounds`] whose invariants (`max_behind_us <= max_ahead_us <= MAX_CLOCK_BOUND_US`
/// and `max_rate_ppm <= MAX_CLOCK_RATE_PPM`) are enforced on every construction and decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "WireClockBounds", into = "WireClockBounds")]
pub struct ValidatedClockBounds(ClockBounds);

impl ValidatedClockBounds {
    /// Production default X-7 bounds (`500 ms` behind, `1.5 s` ahead, `500 ppm` rate).
    pub const DEFAULT: Self = Self(ClockBounds::DEFAULT);

    /// Constructs validated bounds, rejecting any envelope that fails [`ClockBounds::is_valid`].
    pub fn new(bounds: ClockBounds) -> Result<Self> {
        if !bounds.is_valid() {
            return Err(Anomaly::from_code(
                rtdb_log::errors::UNWITNESSED,
                "Invalid X-7 ClockBounds envelope",
            ));
        }
        Ok(Self(bounds))
    }

    pub const fn into_inner(self) -> ClockBounds {
        self.0
    }

    pub const fn covers(self, target: Self) -> bool {
        self.0.covers(target.0)
    }

    /// Componentwise maximum of two validated envelopes (always valid because both inputs are valid).
    pub const fn join(self, other: Self) -> Self {
        Self(self.0.join(other.0))
    }
}

impl From<ValidatedClockBounds> for ClockBounds {
    fn from(value: ValidatedClockBounds) -> Self {
        value.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireForkTimeWitness {
    lo_micros: i64,
    hi_micros: i64,
    policy_floor: ValidatedClockBounds,
    effective_bounds: ValidatedClockBounds,
}

impl From<ForkTimeWitness> for WireForkTimeWitness {
    fn from(value: ForkTimeWitness) -> Self {
        Self {
            lo_micros: value.lo_micros,
            hi_micros: value.hi_micros,
            policy_floor: value.policy_floor,
            effective_bounds: value.effective_bounds,
        }
    }
}

impl TryFrom<WireForkTimeWitness> for ForkTimeWitness {
    type Error = &'static str;

    fn try_from(wire: WireForkTimeWitness) -> std::result::Result<Self, Self::Error> {
        let covered = wire.effective_bounds.covers(wire.policy_floor);
        match timing_step::fault(wire.lo_micros, wire.hi_micros, covered) {
            Some(Fault::Inverted) => Err("ForkTimeWitness lower bound exceeds upper bound"),
            Some(Fault::Uncovered) => Err("ForkTimeWitness effective_bounds must cover policy_floor"),
            None => Ok(Self {
                lo_micros: wire.lo_micros,
                hi_micros: wire.hi_micros,
                policy_floor: wire.policy_floor,
                effective_bounds: wire.effective_bounds,
            }),
        }
    }
}

/// Validated keeper-witnessed `[lo_micros, hi_micros]` interval carrying its exact per-answer
/// `policy_floor` and fleet/provenance `effective_bounds` across `Seats`, `HeadAccess`,
/// `LifecycleReadAnswer::ForkTime`, `peer::Request::ReclaimReceiptBirths`, and `ControlPlane`.
///
/// Enforces `lo_micros <= hi_micros`, valid X-7 bounds, and `effective_bounds.covers(policy_floor)`
/// on every construction and deserialization so inverted intervals or mismatched bounds are unrepresentable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "WireForkTimeWitness", into = "WireForkTimeWitness")]
pub struct ForkTimeWitness {
    lo_micros: i64,
    hi_micros: i64,
    policy_floor: ValidatedClockBounds,
    effective_bounds: ValidatedClockBounds,
}

impl ForkTimeWitness {
    /// The hosted clock already accounts for the default policy and the round trip.
    /// A wider skew only costs the difference. A higher rate needs the raw round duration.
    pub fn from_window(window: rtdb_domain::time::TimeWindow, minimum: ValidatedClockBounds) -> Result<Self> {
        let baseline = ClockBounds::DEFAULT;
        let floor = ValidatedClockBounds::DEFAULT.join(minimum);
        let policy = floor.into_inner();
        let unavailable = || Anomaly::from_code(
            rtdb_log::errors::UNWITNESSED, "The clock sample cannot cover the required policy",
        );
        if policy.max_rate_ppm > baseline.max_rate_ppm { return Err(unavailable()); }
        let lo = window.lower().bound_us().checked_sub_unsigned(policy.max_ahead_us - baseline.max_ahead_us)
            .ok_or_else(unavailable)?;
        let hi = window.upper().0.checked_add_unsigned(policy.max_behind_us - baseline.max_behind_us)
            .ok_or_else(unavailable)?;
        Self::from_validated(lo, hi, floor, floor)
    }

    /// Whether this lower bound lies further ahead of `wall` than a true one can, where `wall` lies at most `behind` behind
    /// true time. A node states its keeper round in its own words, so Control compares the round with its own clock.
    pub fn is_ahead_of(&self, wall: Timestamp, behind: Duration) -> bool {
        timing_step::is_ahead(self.lo_micros, wall.0, behind.as_micros())
    }

    /// This witness widened to hold `clock`, the latest instant that Control's own clock allows for now. Widening keeps a true
    /// witness true. What a node states can then neither open a wait early nor end it before Control's clock has passed it.
    pub fn holding(self, clock: Timestamp) -> Self {
        Self {
            lo_micros: timing_step::lower_with(self.lo_micros, clock.0),
            hi_micros: timing_step::upper_with(self.hi_micros, clock.0),
            ..self
        }
    }

    /// Constructs a validated witness from already-validated [`ValidatedClockBounds`] components.
    pub fn from_validated(
        lo_micros: i64,
        hi_micros: i64,
        policy_floor: ValidatedClockBounds,
        effective_bounds: ValidatedClockBounds,
    ) -> Result<Self> {
        if timing_step::fault(lo_micros, hi_micros, effective_bounds.covers(policy_floor)).is_some() {
            return Err(Anomaly::from_code(
                rtdb_log::errors::UNWITNESSED,
                "Invalid ForkTimeWitness interval or policy/effective bounds",
            ));
        }
        Ok(Self { lo_micros, hi_micros, policy_floor, effective_bounds })
    }

    pub const fn lo_micros(self) -> i64 {
        self.lo_micros
    }

    pub const fn hi_micros(self) -> i64 {
        self.hi_micros
    }

    /// Exact per-answer X-7 policy floor enforced on every keeper answer in this round.
    pub const fn policy_floor(self) -> ValidatedClockBounds {
        self.policy_floor
    }

    /// Fleet/provenance envelope (`signed_bounds ∪ policy_floor`) for this round.
    pub const fn effective_bounds(self) -> ValidatedClockBounds {
        self.effective_bounds
    }

    /// Already-widened [`WitnessedLower`] (`<= t_end`).
    #[allow(clippy::expect_used, reason = "Every constructor of the witness takes validated bounds. A lower bound that is not widened could forget a receipt too early.")]
    pub const fn safe_lower(self) -> WitnessedLower {
        WitnessedLower::from_safe_lower(
            SafeLowerBound::from_widened(self.lo_micros, self.effective_bounds.into_inner())
                .expect("ForkTimeWitness validates effective_bounds at construction"),
        )
    }

    /// The upper end of the round, widened like [`Self::safe_lower`] when the witness was built.
    pub const fn safe_upper(self) -> WitnessedUpper {
        WitnessedUpper::from_widened(rtdb_value::timestamp::Timestamp(self.hi_micros))
    }

    /// True iff this witness's `policy_floor` (NOT merely `effective_bounds`) covers `required`.
    pub const fn covers(self, required: ClockBounds) -> bool {
        self.policy_floor.into_inner().covers(required)
    }
}

/// Scope-aware admissible X-7 clock policy required before advancing a durable receipt watermark
/// or birth floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TargetClockPolicy {
    /// Cell-wide admissible policy floor covering every pool in the cell; any reachable pool
    /// witness whose `policy_floor` covers `bounds` is admissible for this target.
    CellWide(ValidatedClockBounds),
    /// Pool-specific admissible policy floor (always at least the cell floor and any durably
    /// persisted `PoolReceiptSweepRow.policy_floor`); never satisfied by a narrower source pool.
    PoolPolicy(ValidatedClockBounds),
}

impl TargetClockPolicy {
    pub const fn bounds(self) -> ValidatedClockBounds {
        match self {
            Self::CellWide(bounds) | Self::PoolPolicy(bounds) => bounds,
        }
    }

    pub const fn clock_bounds(self) -> ClockBounds {
        self.bounds().into_inner()
    }

    /// Monotonically widens this policy with `stronger`, preserving scope kind.
    pub const fn join(self, stronger: ValidatedClockBounds) -> Self {
        match self {
            Self::CellWide(bounds) => Self::CellWide(bounds.join(stronger)),
            Self::PoolPolicy(bounds) => Self::PoolPolicy(bounds.join(stronger)),
        }
    }
}

/// Outcome of the single scope-aware receipt watermark cutoff computation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReceiptCutoff {
    /// Safe nonnegative Unix-millisecond watermark (`issued_at_millis <= cutoff` is expired).
    AdvanceTo(i64),
    /// `witness.policy_floor()` did not cover `target_policy`; watermark MUST NOT advance.
    UncoveredPolicy {
        witness_policy: ValidatedClockBounds,
        target_policy: ValidatedClockBounds,
    },
    /// The exact cutoff fell below the Unix epoch (`< 0`); watermark MUST NOT advance.
    BeforeEpoch,
}

/// Single justified, scope-aware lifecycle-receipt watermark cutoff (`expired_through`).
///
/// Derivation from real admission (`check_receipt_admission` / `admit_receipt_step`) and keeper
/// time (`quorum_online_bounds_with_floor`):
/// 1. **Coverage:** `witness.policy_floor()` (never `effective_bounds`) MUST cover `target_policy`,
///    refusing narrow-source coverage of a wider target and mixed-fleet false coverage.
/// 2. **No double-widening:** `witness.lo_micros()` has ALREADY paid for keeper lead
///    (`max_ahead_us`) once inside Logkeeper (`lo_micros <= t_end`). Rounding down via
///    `div_euclid(1_000)` yields `safe_lower_ms <= t_end_ms`.
/// 3. **Retry reserve from the stamp:** subtracting `ceil_ms(retry_for) + reserve_ms`, with
///    `reserve_ms = max(max_future_skew_millis.max(0), ceil_ms(max(target.max_behind_us, target.max_ahead_us)))`,
///    in exact arithmetic (`receipt_expiry_step::expired_through`) guarantees that any receipt with `issued_at_millis <= cutoff` was
///    stamped at least `retry_for + reserve_ms` before true time, on X-7 alone and without
///    double-widening a wider witness source on a narrower target. Retention is promised from the
///    key's stamp; `reserve_ms` is grace for a stamp's skew, not a safety premise. At-most-once never
///    rests on the stamp: admission re-reads the watermark after claiming a key's row and refuses a
///    key at or below it (`check_receipt_admission`, `admit_receipt_step`).
pub fn receipt_watermark_cutoff(
    witness: &ForkTimeWitness,
    target_policy: TargetClockPolicy,
    retry_for: Duration,
    max_future_skew_millis: i64,
) -> ReceiptCutoff {
    let required = target_policy.bounds();
    let target = required.into_inner();
    let margin_us = timing_step::margin(target.max_behind_us, target.max_ahead_us);
    let expired = crate::receipt_expiry_step::expired_through(
        witness.lo_micros(), retry_for.as_secs(), retry_for.subsec_nanos(), max_future_skew_millis, margin_us,
    );
    match timing_step::cutoff(witness.covers(target), expired) {
        Cutoff::Uncovered => ReceiptCutoff::UncoveredPolicy {
            witness_policy: witness.policy_floor(),
            target_policy: required,
        },
        Cutoff::BeforeEpoch => ReceiptCutoff::BeforeEpoch,
        Cutoff::Through(through) => ReceiptCutoff::AdvanceTo(through),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bounds_120s() -> ValidatedClockBounds {
        ValidatedClockBounds::new(ClockBounds::new(120_000_000, 120_000_000, 500).unwrap()).unwrap()
    }

    #[test]
    fn bounded_clock_applies_only_additional_skew_and_refuses_overflow() {
        use rtdb_domain::time::TimeWindow;
        let window = TimeWindow::from_bound(200_000_000, 2_000_000).unwrap();
        let sample = ForkTimeWitness::from_window(window, ValidatedClockBounds::DEFAULT).unwrap();
        assert_eq!((sample.lo_micros(), sample.hi_micros()), (200_000_000, 202_000_000));
        let wide = ForkTimeWitness::from_window(window, bounds_120s()).unwrap();
        assert_eq!(wide.policy_floor(), bounds_120s());
        assert_eq!((wide.lo_micros(), wide.hi_micros()), (81_500_000, 321_500_000));
        let edge = TimeWindow::from_bound(i64::MAX as u64 - 1, 0).unwrap();
        assert!(ForkTimeWitness::from_window(edge, bounds_120s()).is_err());
    }

    fn witness_at_ms(lo_ms: i64, policy: ValidatedClockBounds, effective: ValidatedClockBounds) -> ForkTimeWitness {
        ForkTimeWitness::from_validated(lo_ms * 1_000, lo_ms * 1_000 + 1_000, policy, effective).unwrap()
    }

    #[test]
    fn a_witness_is_ahead_only_past_what_the_clock_can_lie_behind() {
        let witness = witness_at_ms(61_000, ValidatedClockBounds::DEFAULT, ValidatedClockBounds::DEFAULT);
        let behind = Duration::from_secs(60);
        assert!(!witness.is_ahead_of(Timestamp(1_000_000), behind));
        assert!(witness.is_ahead_of(Timestamp(999_999), behind));
        let end = ForkTimeWitness::from_validated(i64::MAX, i64::MAX, ValidatedClockBounds::DEFAULT, ValidatedClockBounds::DEFAULT).unwrap();
        assert!(end.is_ahead_of(Timestamp(i64::MAX - 60_000_001), behind));
    }

    #[test]
    fn cutoff_distinguishes_120s_vs_60s_margin_at_24h_plus_65s() {
        let l_ms = millis(RETRY_FOR) + 65_000;
        let skew_ms = 60_000;
        let default_b = ValidatedClockBounds::DEFAULT;
        let wide_b = bounds_120s();

        // Under 1.5 s policy with 60 s skew: L - 24h - 60s = +5,000 ms.
        let w_default = witness_at_ms(l_ms, default_b, default_b);
        assert_eq!(
            receipt_watermark_cutoff(&w_default, TargetClockPolicy::PoolPolicy(default_b), RETRY_FOR, skew_ms),
            ReceiptCutoff::AdvanceTo(5_000),
        );

        // Under 120 s policy with 60 s skew: L - 24h - 120s = -55,000 ms => BeforeEpoch (no advance).
        let w_wide = witness_at_ms(l_ms, wide_b, wide_b);
        assert_eq!(
            receipt_watermark_cutoff(&w_wide, TargetClockPolicy::PoolPolicy(wide_b), RETRY_FOR, skew_ms),
            ReceiptCutoff::BeforeEpoch,
        );

        // At L = 24h + 120s exactly under 120 s policy: cutoff == 0 (AdvanceTo(0)).
        let w_wide_epoch = witness_at_ms(millis(RETRY_FOR) + 120_000, wide_b, wide_b);
        assert_eq!(
            receipt_watermark_cutoff(&w_wide_epoch, TargetClockPolicy::PoolPolicy(wide_b), RETRY_FOR, skew_ms),
            ReceiptCutoff::AdvanceTo(0),
        );
    }

    #[test]
    fn narrow_source_and_mixed_fleet_cannot_cover_wider_target_while_wide_covers_narrow_without_double_widening() {
        let l_ms = millis(RETRY_FOR) + 65_000;
        let skew_ms = 60_000;
        let default_b = ValidatedClockBounds::DEFAULT;
        let wide_b = bounds_120s();

        // Narrow source (1.5 s) -> wide target (120 s): refused!
        let narrow = witness_at_ms(l_ms, default_b, default_b);
        assert_eq!(
            receipt_watermark_cutoff(&narrow, TargetClockPolicy::PoolPolicy(wide_b), RETRY_FOR, skew_ms),
            ReceiptCutoff::UncoveredPolicy { witness_policy: default_b, target_policy: wide_b },
        );

        // Mixed fleet (effective = 120 s, policy_floor = 1.5 s) -> wide target (120 s): refused!
        let mixed = witness_at_ms(l_ms, default_b, wide_b);
        assert_eq!(
            receipt_watermark_cutoff(&mixed, TargetClockPolicy::PoolPolicy(wide_b), RETRY_FOR, skew_ms),
            ReceiptCutoff::UncoveredPolicy { witness_policy: default_b, target_policy: wide_b },
        );

        // Wide source (120 s) -> narrow target (1.5 s): covered and uses target's 60 s margin
        // without double-widening the source's already-subtracted 120 s keeper lead.
        let wide = witness_at_ms(l_ms, wide_b, wide_b);
        assert_eq!(
            receipt_watermark_cutoff(&wide, TargetClockPolicy::PoolPolicy(default_b), RETRY_FOR, skew_ms),
            ReceiptCutoff::AdvanceTo(5_000),
        );
    }

    #[test]
    fn cutoff_handles_rounding_negative_skew_and_overflow_without_false_advance() {
        let default_b = ValidatedClockBounds::DEFAULT;
        let skew_ms = 60_000;

        // Sub-ms floor: (24h + 65s) ms + 999 us still yields exact 5_000 ms (not 5_001).
        let sub_ms = ForkTimeWitness::from_validated(
            (millis(RETRY_FOR) + 65_000) * 1_000 + 999,
            (millis(RETRY_FOR) + 65_000) * 1_000 + 2_000,
            default_b,
            default_b,
        )
        .unwrap();
        assert_eq!(
            receipt_watermark_cutoff(&sub_ms, TargetClockPolicy::CellWide(default_b), RETRY_FOR, skew_ms),
            ReceiptCutoff::AdvanceTo(5_000),
        );

        // Negative skew clamps at 0 (still reserves target's 1.5 s margin, never advances past it).
        assert_eq!(
            receipt_watermark_cutoff(&sub_ms, TargetClockPolicy::CellWide(default_b), RETRY_FOR, -10_000),
            ReceiptCutoff::AdvanceTo(63_500),
        );

        // Sub-ms retry_for rounds UP (1 ns -> 1 ms).
        let one_ms = witness_at_ms(1_501, default_b, default_b);
        assert_eq!(
            receipt_watermark_cutoff(&one_ms, TargetClockPolicy::CellWide(default_b), Duration::from_nanos(1), 0),
            ReceiptCutoff::AdvanceTo(0),
        );

        // Duration::MAX, i64::MIN, i64::MAX skew never overflow or falsely advance.
        let high = ForkTimeWitness::from_validated(i64::MAX - 10, i64::MAX, default_b, default_b).unwrap();
        assert_eq!(
            receipt_watermark_cutoff(&high, TargetClockPolicy::CellWide(default_b), Duration::MAX, skew_ms),
            ReceiptCutoff::BeforeEpoch,
        );
        assert_eq!(
            receipt_watermark_cutoff(&high, TargetClockPolicy::CellWide(default_b), RETRY_FOR, i64::MAX),
            ReceiptCutoff::BeforeEpoch,
        );
        let min_w = ForkTimeWitness::from_validated(i64::MIN, i64::MIN, default_b, default_b).unwrap();
        assert_eq!(
            receipt_watermark_cutoff(&min_w, TargetClockPolicy::CellWide(default_b), Duration::ZERO, 0),
            ReceiptCutoff::BeforeEpoch,
        );
    }

    #[test]
    fn validated_bounds_and_witness_reject_invalid_wire_payloads() {
        // Invalid ClockBounds: max_behind_us > max_ahead_us.
        let bad_bounds = serde_json::json!({ "max_behind_us": 2_000_000, "max_ahead_us": 1_000_000, "max_rate_ppm": 500 });
        assert!(serde_json::from_value::<ValidatedClockBounds>(bad_bounds).is_err());

        // Inverted witness interval (lo > hi).
        let bad_interval = serde_json::json!({
            "lo_micros": 200,
            "hi_micros": 100,
            "policy_floor": ValidatedClockBounds::DEFAULT,
            "effective_bounds": ValidatedClockBounds::DEFAULT,
        });
        assert!(serde_json::from_value::<ForkTimeWitness>(bad_interval).is_err());

        // Effective bounds narrower than policy floor.
        let bad_cover = serde_json::json!({
            "lo_micros": 100,
            "hi_micros": 200,
            "policy_floor": bounds_120s(),
            "effective_bounds": ValidatedClockBounds::DEFAULT,
        });
        assert!(serde_json::from_value::<ForkTimeWitness>(bad_cover).is_err());
    }
}
